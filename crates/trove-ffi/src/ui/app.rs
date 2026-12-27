//! Top-level `TroveUiApp` factory borrowing an existing `TroveLibrary` connection and
//! wiring SQLite / OPFS-SQLite journal & workspace persistence, single-root coordinator
//! ownership, and unified child session shutdown.

use super::{
    ActiveStageMedia, ClosableSession, Delivery, InFlightTracker, MEDIA_READ_DRAIN_TIMEOUT,
    R3PrivateHostDrain, R3PrivateMeta, RouteCancelMeta, SaveAsLedgerStore, SubscriptionCancelMeta,
    SyncedStageSignature, TroveUiActionCenter, TroveUiActivity, TroveUiCommandJournal,
    TroveUiConnection, TroveUiCoordinatorHandle, TroveUiInspector, TroveUiMediaStage,
    TroveUiPortableManagement, TroveUiRoutes, TroveUiSubscriptions, TroveUiThumbnails, TroveUiView,
    TroveUiViewEditor, TroveUiWorkspace, UiCloseReport, UiFactEvent, UiFfiError,
    UiManagementTransportCallback, UiRowActionTarget, UiSession, UiSnapshotEnvelope,
    UiStoragePort, WorkspaceStageBindingSlot,
    action_driver::execute_action_work_with_journal_checkpoint,
    activity_host_generation, adjacent,
    app_state::{
        AppCoordinator, AppTargetState, ChildEntry, ChildRegistry, ChildTag, ManagementScope,
        RemoteSyncPeer, TrackedCommitEntry, compute_library_identity, push_unique_session,
    },
    check_local_files_visibility, coordinator,
    journal_store::AppJournalCommandStore,
    map_library_error_to_stage_error, map_media_error_to_stage_error, media_host_generation,
    parse_view_open_context, portable_management, portable_unix_ms, r3_classify_route_work,
    r3_classify_subscription_work,
    receipts::PendingWorkDirective,
    registry, rows, serialize_media_stage_snapshot, serialize_routes_snapshot,
    serialize_subscriptions_snapshot, serialize_thumbnail_window_snapshot,
    storage::{self, SqliteJournalStoragePort},
    sync_media_stage_binding, workspace_store,
};
#[cfg(unix)]
use super::app_state::LiveManagementRecord;
use crate::{
    MediaCommand,
    library::{LibraryError, LibraryMediaOpenTarget, TroveLibrary, TroveLibraryMedia},
};
use futures::{StreamExt, future::join_all};
use rust_runtime::CancellationToken;
use rust_state::{ClaimAuthority, Input, MonotonicClock, Store, drive_debounce};
use serde::Serialize;
#[cfg(unix)]
use std::sync::atomic::AtomicU64;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
};
use tokio::sync::{Notify, watch};
use trove_core::library::{
    ItemReadVersion, ItemVersion, Library,
    views::{
        ViewRecord, ViewSpec,
        presets::{AppBuiltinMountRefs, AppBuiltinViewPreset, app_builtin_views_with_refs},
    },
};
use trove_ui::{
    ActionCenter, ActionCenterSnapshot, ActionIntent, ActivityIntent, ActivityReply,
    ActivitySession, ActivitySnapshot, ActivityWork, BatchViewOpenContext, BuiltinViewAlias,
    CommandPersistenceStore, ConnectionIntent, ConnectionPhase, ConnectionReply, ConnectionSession,
    ConnectionSnapshot, ConnectionWork, DirectoryMountContext, DualClassCommandJournal,
    InspectorReply, InspectorSession, InspectorSnapshot, InspectorWork, MediaSequenceSource,
    MediaSequenceWindow, MediaStageFact, MediaStageIntent, MediaStageReply, MediaStageSession,
    MediaStageSnapshot, MediaStageWork, PageRequestDirection, ResourceBudget, RouteOps,
    RouteOpsIntent, RouteOpsSnapshot, SubscriptionOps, SubscriptionOpsIntent,
    SubscriptionOpsSnapshot, ThumbnailWindowSession, ThumbnailWindowSnapshot, ThumbnailWork,
    UiError, UiErrorCode, VIEW_PAGE_SIZE, ViewIntent, ViewReference, ViewReply, ViewSession,
    ViewSnapshot, ViewWork, WorkspaceReply, WorkspaceSession, WorkspaceSnapshot,
    WorkspaceWork, build_batch_view_context, build_batch_works_view_spec,
    driver::{
        CANONICAL_BUILTIN_SIMILAR_SEED, execute_connection_work, execute_inspector_work,
        execute_view_work, fulfill_media_stage_boundary_request, list_persisted_views,
        resolve_media_sequence_for_source, resolve_view_reference,
    },
    management_ops::{routes::RouteOpsExpected, subscriptions::SubscriptionOpsExpected},
};
use weft_core::{ErrorCode, client::Client};

#[derive(Serialize)]
struct ViewListEnvelope {
    builtin: Vec<AppBuiltinViewPreset>,
    persisted: Vec<ViewRecord>,
}

impl ViewListEnvelope {
    async fn load(library: &Library) -> Result<String, UiFfiError> {
        let persisted = match list_persisted_views(library).await {
            Ok(records) => records,
            Err(err)
                if matches!(
                    err.code,
                    ErrorCode::NotFound | ErrorCode::FailedPrecondition
                ) =>
            {
                Vec::new()
            }
            Err(err) => return Err(UiFfiError::from(err)),
        };
        let mut builtin = app_builtin_views_with_refs(
            &AppBuiltinMountRefs::default(),
            CANONICAL_BUILTIN_SIMILAR_SEED.to_owned(),
        );
        for preset in &mut builtin {
            if let Some(alias) = BuiltinViewAlias::from_alias(&preset.id) {
                let resolved = resolve_view_reference(library, alias.canonical_id()).await?;
                preset.spec = resolved.spec;
            }
        }
        serde_json::to_string(&ViewListEnvelope { builtin, persisted })
            .map_err(UiFfiError::serialization)
    }
}

#[derive(Serialize)]
struct ResolvedViewReferenceWire {
    view_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    persisted_item_id: Option<String>,
    #[serde(
        default,
        with = "trove_ui::item_version_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    definition_version: Option<ItemVersion>,
    spec: ViewSpec,
}

#[derive(Serialize)]
struct ResolvedMediaSequenceWire {
    window: MediaSequenceWindow,
    group_index: usize,
    member_index: usize,
}

async fn load_workspace_or_new_async(
    workspace_id: &str,
    ws_store: &workspace_store::WorkspaceStore,
) -> Result<WorkspaceSession, UiFfiError> {
    if let Some(snap) = ws_store.load_snapshot().await? {
        return Ok(WorkspaceSession::from_persisted_snapshot(snap));
    }
    Ok(WorkspaceSession::new(workspace_id))
}

fn load_workspace_or_new_sync_legacy(
    workspace_id: &str,
    store_path: Option<&str>,
) -> Result<WorkspaceSession, UiFfiError> {
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(path) = store_path
        && let Some(snap) = workspace_store::WorkspaceStore::load_snapshot_blocking_legacy(path)?
    {
        return Ok(WorkspaceSession::from_persisted_snapshot(snap));
    }
    #[cfg(target_arch = "wasm32")]
    let _ = store_path;
    Ok(WorkspaceSession::new(workspace_id))
}

/// Top-level UI session coordinator borrowing an existing `TroveLibrary` connection.
#[derive(uniffi::Object)]
pub struct TroveUiApp {
    pub(super) library: Arc<TroveLibrary>,
    pub(super) core_library: Arc<Library>,
    ui_client: Arc<tokio::sync::Mutex<Option<Client>>>,
    pub(super) node_id: String,
    pub(super) command_store: Arc<AppJournalCommandStore>,
    journal: Arc<Mutex<DualClassCommandJournal>>,
    workspace_files: Arc<workspace_store::WorkspaceFiles>,
    has_durable_journal_path: bool,
    closed: AtomicBool,
    pub(super) registry: Arc<ChildRegistry>,
    pub(super) coordinator: Arc<AppCoordinator>,
    action_center_init: tokio::sync::Mutex<()>,
    #[cfg(unix)]
    online_media: Arc<tokio::sync::Mutex<Option<Arc<crate::TroveMediaBrowser>>>>,
    retained_action_center: Arc<Mutex<Option<Arc<TroveUiActionCenter>>>>,
    close_report: Mutex<Option<watch::Receiver<Option<UiCloseReport>>>>,
}

#[cfg(unix)]
#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveUiApp {
    /// A local device may run its own approved media plugins without a daemon.
    /// Existing remote handles and explicit write restrictions do not grant that authority.
    pub async fn online_media(&self) -> Result<Option<Arc<crate::TroveMediaBrowser>>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let mut browser = self.online_media.lock().await;
        let state = self
            .coordinator
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if state.read_only_ceiling
            || !state.can_write_views
            || state.explicit_local_mgmt == Some(false)
            || self.library.native_host().is_none()
            || self.library.is_remote_media()
        {
            return Ok(None);
        }
        Ok(Some(
            browser
                .get_or_insert_with(|| {
                    crate::TroveMediaBrowser::with_management(
                        self.library.clone(),
                        Arc::downgrade(&self.coordinator),
                    )
                })
                .clone(),
        ))
    }

    pub async fn revoke_online_media(&self) -> Result<(), UiFfiError> {
        let mut slot = self.online_media.lock().await;
        let clean = if let Some(browser) = slot.as_ref() {
            browser.drain().await
        } else {
            true
        };
        slot.take();
        if !clean {
            return Err(UiFfiError::Internal {
                message: "media cleanup failed".into(),
            });
        }
        Ok(())
    }
}

#[uniffi::export]
impl TroveUiApp {
    /// Construct a `TroveUiApp` reusing an already-opened `TroveLibrary` connection.
    /// Never opens a second `TroveHost`, library SQLite database, or transport pool.
    ///
    /// Uses `SqliteJournalStoragePort` by default (Native SQLite or Web OPFS SQLite for both
    /// local OPFS libraries and remote HTTPS libraries) and fails closed on corrupt or read-only
    /// paths rather than silently degrading to in-memory storage.
    #[uniffi::constructor]
    pub fn from_library(
        library: Arc<TroveLibrary>,
        node_id: String,
        command_store_path: Option<String>,
    ) -> Result<Arc<Self>, UiFfiError> {
        if library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        if node_id.contains('\0') {
            return Err(UiFfiError::invalid_input("node_id must not contain NUL"));
        }
        let normalized_node = if node_id.trim().is_empty() {
            "local".to_owned()
        } else {
            node_id
        };
        if let Some(path) = &command_store_path
            && (path.trim().is_empty() || path.contains('\0'))
        {
            return Err(UiFfiError::invalid_input(
                "command_store_path must be a non-empty valid path",
            ));
        }

        let (core_lib, independent_client) = library.core_library();
        let core_library = Arc::new(core_lib);
        let registry = ChildRegistry::new();
        let local_management_authorized = library.has_management_sock();
        let library_is_remote = library.is_remote_media();
        let workspace_id = library.workspace_id().to_owned();
        let backing_identity = library.backing_identity();
        let library_identity = compute_library_identity(&backing_identity);

        let (initial_journal, sqlite_port) = storage::make_sqlite_journal_for_app(
            &backing_identity,
            &library_identity,
            &normalized_node,
            &workspace_id,
            command_store_path.as_deref(),
        )?;
        let has_durable_journal_path =
            cfg!(target_arch = "wasm32") || command_store_path.is_some();

        let coordinator = Arc::new(AppCoordinator {
            node_id: normalized_node.clone(),
            workspace_id: workspace_id.clone(),
            library_identity,
            library_is_remote,
            library: library.clone(),
            core_library: core_library.clone(),
            registry: registry.clone(),
            target_state: Mutex::new(AppTargetState {
                library_has_local_mgmt_sock: local_management_authorized,
                explicit_local_mgmt: None,
                explicit_remote_mgmt: None,
                explicit_mgmt_node_id: None,
                management_authority_epoch: 1,
                #[cfg(unix)]
                live_managements: BTreeMap::new(),
                #[cfg(unix)]
                live_imports: Weak::new(),
                remote_sync: None,
                read_only_ceiling: false,
                can_write_views: true,
            }),
            tracked_commits: Arc::new(Mutex::new(BTreeMap::new())),
            save_as_ledger: SaveAsLedgerStore::new(),
            #[cfg(unix)]
            next_mgmt_handle_id: AtomicU64::new(1),
        });

        let journal = Arc::new(Mutex::new(initial_journal));
        let command_store = Arc::new(AppJournalCommandStore::new(
            journal.clone(),
            Some(sqlite_port),
            workspace_id,
        ));

        Ok(Arc::new(Self {
            library,
            core_library,
            ui_client: Arc::new(tokio::sync::Mutex::new(independent_client)),
            node_id: normalized_node,
            command_store,
            journal,
            workspace_files: Arc::new(workspace_store::WorkspaceFiles::default()),
            has_durable_journal_path,
            closed: AtomicBool::new(false),
            registry,
            coordinator,
            action_center_init: tokio::sync::Mutex::new(()),
            #[cfg(unix)]
            online_media: Arc::default(),
            retained_action_center: Arc::new(Mutex::new(None)),
            close_report: Mutex::new(None),
        }))
    }

    /// Open a workspace session (tabs, 3-state sidebar pins, pane trees, layout solver,
    /// dual-playback audio ownership). Supplying `persisted_json` restores tabs/ratios/positions
    /// with all media panes forced paused for safe restart recovery.
    pub fn open_workspace(
        &self,
        persisted_json: Option<String>,
    ) -> Result<Arc<TroveUiWorkspace>, UiFfiError> {
        self.open_workspace_with_store(persisted_json, None)
    }

    /// Open a workspace session with an optional durable SQLite persistence path.
    /// On commit/close, `PersistWorkspace` atomically commits to SQLite and surfaces real I/O
    /// errors; `DrainTabResources` and `DrainAllSessions` close bound child sessions in
    /// `TroveUiApp`'s registry and await their real `UiCloseReport`s.
    pub fn open_workspace_with_store(
        &self,
        persisted_json: Option<String>,
        store_path: Option<String>,
    ) -> Result<Arc<TroveUiWorkspace>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if let Some(path) = &store_path
            && (path.trim().is_empty() || path.contains('\0'))
        {
            return Err(UiFfiError::invalid_input(
                "workspace store_path must be a non-empty valid path",
            ));
        }

        let initial = match persisted_json {
            Some(json) => {
                let snap: WorkspaceSnapshot =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                WorkspaceSession::from_persisted_snapshot(snap)
            }
            None => load_workspace_or_new_sync_legacy(
                self.library.workspace_id(),
                store_path.as_deref(),
            )?,
        };

        let registry = self.registry.clone();
        let workspace_key = self.coordinator_workspace_key();
        let (workspace_store, effective_store_path) = match store_path {
            Some(path) => (self.workspace_files.open(Some(&path)), Some(path)),
            None if self.has_durable_journal_path => (
                self.workspace_files
                    .open_in_journal(self.command_store.current_journal(), &workspace_key),
                Some(workspace_key),
            ),
            None => (self.workspace_files.open(None), None),
        };
        let drain_errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let in_flight = Arc::new(InFlightTracker::default());
        let fact_sink: Arc<OnceLock<rust_state::EventLog<UiFactEvent>>> = Arc::new(OnceLock::new());

        let drv_store_path = effective_store_path;
        let writer = workspace_store.clone();
        let drv_drain_errs = drain_errors.clone();
        let drv_in_flight = in_flight.clone();
        let drv_facts = fact_sink.clone();
        let ws_clock = MonotonicClock::default();
        let drv_clock = ws_clock.clone();

        let session = UiSession::start_from_store_with_clock(
            Store::new(initial),
            ws_clock,
            |_: &WorkspaceSnapshot| 0,
            |view, work| {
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
            },
            rows::Layout::Plain,
            Delivery::Host {
                generation: |work| work.directive().map(|_| 1),
                reserve: WorkspaceSession::host_slots,
                reply_slots: |_, _| 0,
                private_slots: |_| 0,
            },
            move |_id, work, cancel| {
                let registry = registry.clone();
                let store_path = drv_store_path.clone();
                let writer = writer.clone();
                let clock = drv_clock.clone();
                let revision =
                    matches!(work, WorkspaceWork::PersistWorkspace { .. }).then(|| writer.issue());
                let drain_errs = drv_drain_errs.clone();
                let facts = drv_facts.clone();
                let op_guard = matches!(
                    work,
                    WorkspaceWork::PersistWorkspace { .. }
                        | WorkspaceWork::DrainTabResources { .. }
                        | WorkspaceWork::DrainAllSessions { .. }
                )
                .then(|| drv_in_flight.enter());

                async move {
                    let _op_guard = op_guard;
                    match work {
                        WorkspaceWork::DebounceTimer { slot, deadline } => {
                            if drive_debounce(&clock, deadline.into_debounce_deadline(), cancel)
                                .await
                            {
                                Ok(WorkspaceReply::DebounceTimerFired { slot })
                            } else {
                                Err(rust_state::ActorError::Cancelled)
                            }
                        }
                        WorkspaceWork::PersistWorkspace { snapshot } => {
                            if let (Some(path), Some(revision)) = (store_path, revision)
                                && let Some(message) =
                                    writer.persist(revision, &path, &snapshot).await
                            {
                                if let Some(tx) = facts.get() {
                                    let _ = tx.push(UiFactEvent {
                                        cursor: 0,
                                        kind: "workspace_persist_failed".into(),
                                        json: serde_json::json!({
                                            "kind": "workspace_persist_failed",
                                            "error": message,
                                        })
                                        .to_string(),
                                    });
                                }
                                return Ok(WorkspaceReply::PersistFailed { error: message });
                            }
                            Ok(WorkspaceReply::Persisted)
                        }
                        WorkspaceWork::DrainTabResources {
                            tab_id,
                            view_session_ids,
                            media_pane_ids,
                            ..
                        } => {
                            let targets =
                                registry.live_matching(&view_session_ids, &media_pane_ids);
                            let reports =
                                join_all(targets.iter().map(|child| child.close_erased())).await;
                            let mut errs = drain_errs.lock().unwrap_or_else(|err| err.into_inner());
                            for report in reports {
                                if !report.clean {
                                    errs.extend(report.errors);
                                }
                            }
                            Ok(WorkspaceReply::TabDrained { tab_id })
                        }
                        WorkspaceWork::DrainAllSessions {
                            view_session_ids,
                            media_pane_ids,
                            ..
                        } => {
                            let mut targets =
                                registry.live_matching(&view_session_ids, &media_pane_ids);
                            for child in registry.live_non_workspace_sessions() {
                                push_unique_session(&mut targets, child);
                            }
                            let reports =
                                join_all(targets.iter().map(|child| child.close_erased())).await;
                            let mut errs = drain_errs.lock().unwrap_or_else(|err| err.into_inner());
                            for report in reports {
                                if !report.clean {
                                    errs.extend(report.errors);
                                }
                            }
                            Ok(WorkspaceReply::AllSessionsDrained)
                        }
                        WorkspaceWork::CloneViewSession { .. }
                        | WorkspaceWork::OpenMediaInPane { .. }
                        | WorkspaceWork::PauseMediaPane { .. }
                        | WorkspaceWork::ResumeMediaPane { .. }
                        | WorkspaceWork::MuteAudioPane { .. }
                        | WorkspaceWork::ApplyAudioState { .. }
                        | WorkspaceWork::StopAudioTrack { .. } => {
                            Err(rust_state::ActorError::ExecutorStopped)
                        }
                    }
                }
            },
        )?;
        let _ = fact_sink.set(session.fact_sender());
        let handle = Arc::new(TroveUiWorkspace {
            session,
            workspace_store,
            drain_errors,
            in_flight,
        });
        self.registry
            .try_register_sync(ChildTag::Workspace, &handle)?;
        Ok(handle)
    }

    /// Open a live `ViewSession` bound to `trove_core::library::Library` + `Library::watch()`.
    pub async fn open_view(
        &self,
        session_id: String,
        view_id: String,
        spec_json: Option<String>,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if session_id.trim().is_empty() || view_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "session_id and view_id must be non-empty",
            ));
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        let (effective_view_id, spec, definition_version, canonical_alias) = match spec_json {
            Some(json) => {
                let spec: ViewSpec =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                spec.validate().map_err(UiFfiError::from)?;
                let alias = BuiltinViewAlias::from_alias(&view_id);
                (view_id, spec, None, alias)
            }
            None => {
                let resolved = self.coordinator.resolve_view_for_host(&view_id).await?;
                let alias = match resolved.reference {
                    ViewReference::BuiltinAlias { alias } => Some(alias),
                    _ => None,
                };
                (
                    resolved.view_id,
                    resolved.spec,
                    resolved.definition_version,
                    alias,
                )
            }
        };
        self.open_view_session(
            session_id,
            effective_view_id,
            spec,
            definition_version,
            None,
            canonical_alias,
        )
        .await
    }

    /// Open a live `ViewSession` and atomically restore a serialized view pane context.
    pub async fn open_view_with_context(
        &self,
        session_id: String,
        view_id: String,
        spec_json: Option<String>,
        context_json: Option<String>,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if session_id.trim().is_empty() || view_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "session_id and view_id must be non-empty",
            ));
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        let (effective_view_id, spec, definition_version, canonical_alias) = match spec_json {
            Some(json) => {
                let spec: ViewSpec =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                spec.validate().map_err(UiFfiError::from)?;
                let alias = BuiltinViewAlias::from_alias(&view_id);
                (view_id, spec, None, alias)
            }
            None => {
                let resolved = self.coordinator.resolve_view_for_host(&view_id).await?;
                let alias = match resolved.reference {
                    ViewReference::BuiltinAlias { alias } => Some(alias),
                    _ => None,
                };
                (
                    resolved.view_id,
                    resolved.spec,
                    resolved.definition_version,
                    alias,
                )
            }
        };
        let default_layout = spec.presentation.layout;
        let parsed_context = match context_json {
            Some(ctx_json) if !ctx_json.trim().is_empty() => {
                Some(parse_view_open_context(&ctx_json, default_layout)?)
            }
            _ => None,
        };
        let handle = self
            .open_view_session(
                session_id,
                effective_view_id,
                spec,
                definition_version,
                None,
                canonical_alias,
            )
            .await?;
        if let Some((intent, initial_viewport_anchor)) = parsed_context {
            if let Some(anchor) = initial_viewport_anchor {
                *handle
                    .viewport_anchor
                    .lock()
                    .unwrap_or_else(|err| err.into_inner()) = Some(anchor);
            }
            let _ = handle.session.dispatch(intent).await?;
        }
        Ok(handle)
    }

    /// Open a live `TroveUiView` scoped strictly to an explicit list of authorized imported
    /// `work_ids` from a job batch (D06), immediately requesting its initial page.
    pub async fn open_batch_view(
        &self,
        session_id: String,
        run_command_id: String,
        work_ids: Vec<String>,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        self.open_batch_view_with_context(
            session_id,
            run_command_id,
            work_ids,
            Vec::new(),
            Vec::new(),
        )
        .await
    }

    /// Open a live D06 batch result view carrying deduplicated `work_ids`, newly added/updated
    /// `batch_member_ids`, and `pending_sync_file_ids`, immediately requesting its initial page.
    pub async fn open_batch_view_with_context(
        &self,
        session_id: String,
        run_command_id: String,
        work_ids: Vec<String>,
        batch_member_ids: Vec<String>,
        pending_sync_file_ids: Vec<String>,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if session_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("session_id must be non-empty"));
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        let (spec, ctx) = build_batch_view_context(
            &run_command_id,
            &work_ids,
            &batch_member_ids,
            &pending_sync_file_ids,
        )?;
        self.open_batch_view_inner(session_id, spec, ctx).await
    }

    /// Open a live D06 batch result view directly from a serialized `BatchViewOpenContext` JSON.
    pub async fn open_batch_view_json(
        &self,
        session_id: String,
        batch_context_json: String,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if session_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("session_id must be non-empty"));
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        let ctx: BatchViewOpenContext =
            serde_json::from_str(&batch_context_json).map_err(UiFfiError::invalid_json)?;
        let spec = build_batch_works_view_spec(&ctx.run_command_id, &ctx.work_ids)?;
        self.open_batch_view_inner(session_id, spec, ctx).await
    }

    /// Open a live `InspectorSession` backed by `trove_core::library::Library`.
    pub fn open_inspector(&self) -> Result<Arc<TroveUiInspector>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let driver_lib = self.core_library.clone();
        let coordinator = self.coordinator.clone();
        let session = UiSession::start(
            InspectorSession::new(),
            |v: &InspectorSnapshot| v.generation,
            rows::Layout::Plain,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let coord = coordinator.clone();
                async move {
                    if let Err(error) = coord.verify_library_pairing_ui().await {
                        let InspectorWork::LoadDetail { generation, .. } = work;
                        return Ok(InspectorReply::LoadFailed { generation, error });
                    }
                    Ok(execute_inspector_work(&lib, work).await)
                }
            },
        )?;
        let handle = Arc::new(TroveUiInspector { session });
        self.registry
            .try_register_sync(ChildTag::Inspector, &handle)?;
        Ok(handle)
    }

    /// Return the single shared live `ActionCenter` for this `TroveUiApp`, backed by
    /// `trove_core::library::Library` and the SQLite / OPFS-SQLite `AppJournalCommandStore`.
    pub async fn open_action_center(&self) -> Result<Arc<TroveUiActionCenter>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let _init_lock = self.action_center_init.lock().await;
        {
            let state = self
                .registry
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.closing || self.library.is_closed() {
                return Err(UiFfiError::Closed);
            }
            if let Some(existing) = state.action_center.as_ref().and_then(|weak| weak.upgrade())
                && existing.session.snapshot().is_ok()
            {
                *self
                    .retained_action_center
                    .lock()
                    .unwrap_or_else(|err| err.into_inner()) = Some(existing.clone());
                return Ok(existing);
            }
        }
        let persisted = self.command_store.load_unresolved().await?;
        let mut store = Store::new(ActionCenter::from_persisted(persisted));
        if self.coordinator.read_only_ceiling() {
            let _ = store.dispatch(Input::Send(ActionIntent::SetReadOnlyCeiling {
                read_only: true,
            }));
        }
        let driver_lib = self.core_library.clone();
        let driver_store = self.command_store.clone();
        let coordinator = self.coordinator.clone();
        let owner = Arc::new(OnceLock::<Weak<TroveUiActionCenter>>::new());
        let driver_owner = owner.clone();
        let session =
            UiSession::start_from_store(
                store,
                |_: &ActionCenterSnapshot| 0,
                |view, _| serde_json::to_string(view),
                rows::Layout::Plain,
                Delivery::Internal,
                move |_id, work, _cancel| {
                    let lib = driver_lib.clone();
                    let st = driver_store.clone();
                    let coord = coordinator.clone();
                    let owner = driver_owner.clone();
                    async move {
                        Ok(execute_action_work_with_journal_checkpoint(
                            &lib,
                            &st,
                            &coord,
                            work,
                            || owner.get()?.upgrade()?.session.current_view().ok(),
                        )
                        .await)
                    }
                },
            )?;
        let handle = Arc::new(TroveUiActionCenter {
            session,
            core_library: self.core_library.clone(),
            coordinator: self.coordinator.clone(),
            command_store: self.command_store.clone(),
        });
        owner.get_or_init(|| Arc::downgrade(&handle));
        {
            let mut state = self
                .registry
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.closing {
                let erased: Arc<dyn ClosableSession> = handle;
                state.closing_orphans.push(erased);
                return Err(UiFfiError::Closed);
            }
            state
                .children
                .retain(|entry| entry.session.strong_count() > 0);
            let erased: Arc<dyn ClosableSession> = handle.clone();
            state.children.push(ChildEntry {
                tag: ChildTag::ActionCenter,
                session: Arc::downgrade(&erased),
            });
            state.action_center = Some(Arc::downgrade(&handle));
            *self
                .retained_action_center
                .lock()
                .unwrap_or_else(|err| err.into_inner()) = Some(handle.clone());
        }
        Ok(handle)
    }

    /// Open a live `ViewEditorSession` wired directly to `DualClassCommandJournal`
    /// (SQLite / OPFS-SQLite Save-As CAS checkpoints).
    pub async fn open_view_editor(
        &self,
        existing_view_id: Option<String>,
        can_publish_mounts: bool,
    ) -> Result<Arc<TroveUiViewEditor>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let handle = TroveUiViewEditor::open(
            &self.core_library,
            &self.coordinator,
            &self.command_store,
            existing_view_id,
            can_publish_mounts,
        )
        .await?;
        self.registry.register_view_editor_async(&handle).await?;
        Ok(handle)
    }

    /// Open a per-pane `MediaStageSession` bound to this `TroveUiApp`'s real `TroveLibrary`.
    pub fn open_media_stage(&self, pane_id: String) -> Result<Arc<TroveUiMediaStage>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if pane_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("pane_id must be non-empty"));
        }
        let library = self.library.clone();
        let active_media: ActiveStageMedia = Arc::new(Mutex::new(None));
        let pending_playback: Arc<Mutex<Option<(u64, bool)>>> = Arc::new(Mutex::new(None));
        let drv_media = active_media.clone();
        let drv_pending_playback = pending_playback.clone();
        let notify_media = active_media.clone();
        let notify_pending_playback = pending_playback.clone();
        let (adjacent, adjacent_task) = adjacent::start(library.clone());
        let observed = adjacent.clone();

        let session = Arc::new(UiSession::start_from_store_with_notify(
            Store::new(MediaStageSession::new(pane_id.clone())),
            |v: &MediaStageSnapshot| v.media_generation,
            move |view, pending_work| {
                observed.lock().unwrap().observe(view);
                serialize_media_stage_snapshot(view, pending_work)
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
                let library = library.clone();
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
                                return Err(rust_state::ActorError::Closed);
                            }
                            let open_target = adjacent::open_target(&target);
                            match library.open_media_target(open_target).await {
                                Ok(media) => {
                                    if cancel.is_cancelled() {
                                        let _ = media.close().await;
                                        return Err(rust_state::ActorError::Closed);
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
                                    error: trove_ui::MediaStageError {
                                        kind: trove_ui::MediaStageErrorKind::Unavailable,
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
                        MediaStageWork::SetPlayback { .. } | MediaStageWork::ApplyAudio { .. } => {
                            Err(rust_state::ActorError::ExecutorStopped)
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
                        MediaStageWork::RetireNativeMedia { .. }
                        | MediaStageWork::StopAudio { .. }
                        | MediaStageWork::ReleaseSurfaces { .. }
                        | MediaStageWork::AwaitBackendClose { .. } => {
                            Err(rust_state::ActorError::ExecutorStopped)
                        }
                    }
                }
            },
        )?);

        let sequence_page_limit = Arc::new(AtomicU32::new(VIEW_PAGE_SIZE));
        let workspace_binding: WorkspaceStageBindingSlot = Arc::new(Mutex::new(None));
        let workspace_notify = Arc::new(Notify::new());
        let bridge_cancel = CancellationToken::new();

        let bridge_stop = bridge_cancel.clone();
        let bridge_session = session.clone();
        let bridge_core = self.core_library.clone();
        let bridge_coord = self.coordinator.clone();
        let bridge_limit = sequence_page_limit.clone();
        let bridge_ws = workspace_binding.clone();
        let bridge_ws_notify = workspace_notify.clone();
        let bridge_pane_id = pane_id.clone();
        let mut view_rx = session.subscribe_views();
        let bridge_task = rust_runtime::spawn(async move {
            let mut last_synced: Option<SyncedStageSignature> = None;
            loop {
                tokio::select! {
                    biased;
                    _ = bridge_stop.cancelled() => break,
                    changed = view_rx.changed() => {
                        if changed.is_err() || view_rx.borrow_and_update().is_none() { break; }
                    }
                    _ = bridge_ws_notify.notified() => {}
                }
                let Ok(view) = bridge_session.current_view() else {
                    break;
                };
                sync_media_stage_binding(&bridge_session, &bridge_ws, &mut last_synced).await;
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
                            .dispatch(MediaStageIntent::SequenceBoundaryFailed {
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
                    let _ = bridge_session.dispatch(result).await;
                }
            }
        });

        let handle = Arc::new(TroveUiMediaStage {
            adjacent,
            adjacent_task: Arc::new(Mutex::new(Some(adjacent_task))),
            session,
            active_media,
            core_library: self.core_library.clone(),
            coordinator: self.coordinator.clone(),
            sequence_page_limit,
            workspace_binding,
            workspace_notify,
            bridge_cancel,
            bridge_task: Arc::new(Mutex::new(Some(bridge_task))),
        });
        self.registry
            .try_register_sync(ChildTag::MediaStage { pane_id }, &handle)?;
        Ok(handle)
    }

    /// Open a viewport-driven `ThumbnailWindowSession`.
    pub fn open_thumbnails(&self) -> Result<Arc<TroveUiThumbnails>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let session = UiSession::start_from_store(
            Store::new(ThumbnailWindowSession::new(
                "default",
                ResourceBudget::default(),
            )),
            |v: &ThumbnailWindowSnapshot| v.generation,
            serialize_thumbnail_window_snapshot,
            rows::Layout::Plain,
            Delivery::HostClassified {
                generation: |work| {
                    Some(match work {
                        ThumbnailWork::DecodeThumbnail { generation, .. } => *generation,
                        ThumbnailWork::ReleaseLease { .. }
                        | ThumbnailWork::EvictCacheEntry { .. } => 1,
                    })
                },
                classify: coordinator::classify_thumbnail_work,
                reserve: ThumbnailWindowSession::handoff_slots,
                reply_slots: ThumbnailWindowSession::reply_slots,
                private_slots: |_| 0,
            },
            |_, _, _| async { Err(rust_state::ActorError::ExecutorStopped) },
        )?;
        let handle = Arc::new(TroveUiThumbnails { session });
        self.registry
            .try_register_sync(ChildTag::Thumbnails, &handle)?;
        Ok(handle)
    }

    /// Open a unified Rust `TroveUiCoordinatorHandle` enforcing strict single-root ownership
    /// per workspace instance (`Idle -> Opening -> Active -> Closing -> Closed`) and async
    /// SQLite / OPFS-SQLite workspace & command journal persistence.
    pub async fn open_coordinator(
        &self,
        persisted_workspace_json: Option<String>,
        workspace_store_path: Option<String>,
    ) -> Result<Arc<TroveUiCoordinatorHandle>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let workspace_key = self.coordinator_workspace_key();
        let open_guard = self.registry.begin_open_coordinator(&workspace_key)?;
        if let Some(path) = &workspace_store_path
            && (path.trim().is_empty() || path.contains('\0'))
        {
            return Err(UiFfiError::invalid_input(
                "workspace_store_path must be a non-empty valid path",
            ));
        }

        let (ws_store, effective_store_path) = match workspace_store_path {
            Some(path) => (self.workspace_files.open(Some(&path)), Some(path)),
            None if self.has_durable_journal_path => (
                self.workspace_files
                    .open_in_journal(self.command_store.current_journal(), &workspace_key),
                Some(workspace_key),
            ),
            None => (self.workspace_files.open(None), None),
        };

        let initial_workspace = match persisted_workspace_json {
            Some(json) => {
                let snap: WorkspaceSnapshot =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                WorkspaceSession::from_persisted_snapshot(snap)
            }
            None => load_workspace_or_new_async(self.library.workspace_id(), &ws_store).await?,
        };

        let handle = TroveUiCoordinatorHandle::start(
            self.node_id.clone(),
            self.library.workspace_id().to_owned(),
            self.library.clone(),
            self.core_library.clone(),
            self.coordinator.clone(),
            self.command_store.clone(),
            ws_store,
            effective_store_path,
            initial_workspace,
        )
        .await?;
        match self.registry.activate_coordinator(open_guard, &handle) {
            Ok(_close_hook) => Ok(handle),
            Err((open_guard, err)) => {
                let _ = handle.close().await;
                open_guard.rollback();
                Err(err)
            }
        }
    }

    /// Open a portable management business core in R3 Host-Claim mode (Native + WASM, Sink 10b).
    pub fn open_portable_management(
        &self,
        management_node_id: Option<String>,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if let Some(node) = &management_node_id
            && node.contains('\0')
        {
            return Err(UiFfiError::invalid_input(
                "management_node_id must not contain NUL",
            ));
        }
        let (bound_node, initial_auth, caps) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (_, _, mgmt_node) = state.effective_management(&self.node_id);
            let node = management_node_id
                .and_then(|s| {
                    let trimmed = s.trim();
                    (!trimmed.is_empty()).then(|| trimmed.to_owned())
                })
                .unwrap_or_else(|| mgmt_node.unwrap_or_else(|| self.node_id.clone()));
            let initial_auth = state.authorize_target(&self.node_id, &node);
            let mut caps = state.capabilities(&self.node_id, self.coordinator.library_is_remote);
            match initial_auth {
                None => {
                    caps.local_management = false;
                    caps.remote_management = false;
                }
                Some((ManagementScope::Local, _)) => {
                    caps.remote_management = false;
                }
                Some((ManagementScope::Remote, _)) => {
                    caps.local_management = false;
                }
            }
            (node, initial_auth, caps)
        };
        let core = trove_ui::PortableManagementCore::start_host_claim(
            bound_node.clone(),
            self.library.workspace_id().to_owned(),
            caps,
        )?;
        let handle = TroveUiPortableManagement::from_core(
            core,
            self.coordinator.clone(),
            bound_node,
            initial_auth,
        );
        self.registry.try_register_portable_management(&handle)?;
        Ok(handle)
    }

    /// Open a portable management business core driven by a platform transport executor callback.
    #[uniffi::method(callback(
        path = "argument[1]",
        retention = retained,
        threading = may_cross_thread,
        reentrancy = allowed
    ))]
    pub fn open_portable_management_with_transport(
        &self,
        management_node_id: Option<String>,
        transport: Arc<dyn UiManagementTransportCallback>,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if let Some(node) = &management_node_id
            && node.contains('\0')
        {
            return Err(UiFfiError::invalid_input(
                "management_node_id must not contain NUL",
            ));
        }
        let (bound_node, initial_auth, caps) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (_, _, mgmt_node) = state.effective_management(&self.node_id);
            let node = management_node_id
                .and_then(|s| {
                    let trimmed = s.trim();
                    (!trimmed.is_empty()).then(|| trimmed.to_owned())
                })
                .unwrap_or_else(|| mgmt_node.unwrap_or_else(|| self.node_id.clone()));
            let initial_auth = state.authorize_target(&self.node_id, &node);
            let mut caps = state.capabilities(&self.node_id, self.coordinator.library_is_remote);
            match initial_auth {
                None => {
                    caps.local_management = false;
                    caps.remote_management = false;
                }
                Some((ManagementScope::Local, _)) => {
                    caps.remote_management = false;
                }
                Some((ManagementScope::Remote, _)) => {
                    caps.local_management = false;
                }
            }
            (node, initial_auth, caps)
        };
        let executor =
            Arc::new(portable_management::ForeignManagementTransportExecutor::new(transport));
        let core = trove_ui::PortableManagementCore::start_with_transport(
            bound_node.clone(),
            self.library.workspace_id().to_owned(),
            caps,
            executor,
        )?;
        let handle = TroveUiPortableManagement::from_core(
            core,
            self.coordinator.clone(),
            bound_node,
            initial_auth,
        );
        self.registry.try_register_portable_management(&handle)?;
        Ok(handle)
    }

    /// Open a standalone dual-class command journal handle backed by Native SQLite or Web OPFS
    /// SQLite (or reusing this app's active journal when `storage_dir` is `None`).
    pub fn open_command_journal(
        &self,
        storage_dir: Option<String>,
    ) -> Result<Arc<TroveUiCommandJournal>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let journal = match storage_dir {
            Some(dir) => storage::make_sqlite_or_memory_journal(
                Some(&dir),
                &self.coordinator.library_identity,
                &self.coordinator.workspace_id,
            )?,
            None => self
                .journal
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        };
        Ok(TroveUiCommandJournal::from_journal(journal))
    }

    /// Open a dual-class command journal backed by a foreign [`UiStoragePort`] callback.
    #[uniffi::method(callback(
        path = "argument[0]",
        retention = retained,
        threading = may_cross_thread,
        reentrancy = allowed
    ))]
    pub fn open_command_journal_with_port(
        &self,
        port: Arc<dyn UiStoragePort>,
    ) -> Result<Arc<TroveUiCommandJournal>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let adapter = Arc::new(storage::ForeignStoragePortAdapter::new(port));
        Ok(TroveUiCommandJournal::from_journal(
            DualClassCommandJournal::new(adapter),
        ))
    }

    /// Attach a custom [`UiStoragePort`] to this `TroveUiApp` instance for column preference
    /// and dual-class journal persistence (Sink 9b + Sink 10a).
    #[uniffi::method(callback(
        path = "argument[0]",
        retention = retained,
        threading = may_cross_thread,
        reentrancy = allowed
    ))]
    pub fn attach_storage_port(&self, port: Arc<dyn UiStoragePort>) -> Result<(), UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let adapter = Arc::new(storage::ForeignStoragePortAdapter::new(port));
        self.command_store
            .replace_journal(DualClassCommandJournal::new(adapter), None);
        Ok(())
    }

    /// Load normalized `ListColumnPreferences` JSON via Rust's unified storage port (Sink 9b).
    pub async fn load_list_column_preferences_json(
        &self,
        view_key: String,
    ) -> Result<Option<String>, UiFfiError> {
        let journal = self
            .journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        storage::load_column_preferences_from_journal(&journal, &view_key).await
    }

    /// Validate and save `ListColumnPreferences` JSON via Rust's unified storage port (Sink 9b).
    pub async fn save_list_column_preferences_json(
        &self,
        view_key: String,
        prefs_json: String,
    ) -> Result<(), UiFfiError> {
        let journal = self
            .journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        storage::save_column_preferences_to_journal(&journal, &view_key, &prefs_json).await
    }

    /// Open a `ConnectionSession` wired to live route/readiness verification and real CRDT
    /// sync-watermark settlement checks against the underlying `Library` connection.
    pub fn open_connection(&self) -> Result<Arc<TroveUiConnection>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let driver_lib = self.core_library.clone();
        let bound_node_id = self.node_id.clone();
        let bound_workspace_id = self.library.workspace_id().to_owned();
        let coordinator = self.coordinator.clone();

        let mut store = Store::new(ConnectionSession::new(
            self.node_id.clone(),
            self.library.workspace_id(),
        ));
        let initial_caps = self.coordinator.capabilities();
        let _ = store.dispatch(Input::Send(ConnectionIntent::UpdateCapabilities {
            capabilities: initial_caps,
        }));
        let prior_commits: Vec<(String, TrackedCommitEntry)> = self
            .coordinator
            .tracked_commits
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .iter()
            .map(|(cid, entry)| (cid.clone(), entry.clone()))
            .collect();
        let mut confirmed_by_watermark: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (commit_id, entry) in prior_commits {
            let _ = store.dispatch(Input::Send(ConnectionIntent::RecordLocalWrite {
                commit_id: commit_id.clone(),
                local_version: entry.local_version,
                remote_sync_configured: entry.remote_sync_configured,
            }));
            if let Some(wm) = entry.confirmed_watermark {
                confirmed_by_watermark
                    .entry(wm)
                    .or_default()
                    .push(commit_id);
            }
        }
        for (watermark, commit_ids) in confirmed_by_watermark {
            let _ = store.dispatch(Input::Send(ConnectionIntent::ConfirmRemoteWatermark {
                commit_ids,
                watermark,
            }));
        }

        let session = UiSession::start_from_store(
            store,
            |v: &ConnectionSnapshot| v.route_generation,
            |view, _| serde_json::to_string(view),
            rows::Layout::Plain,
            Delivery::Internal,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let bound_node_id = bound_node_id.clone();
                let bound_workspace_id = bound_workspace_id.clone();
                let coord = coordinator.clone();
                async move {
                    if let Err(error) = coord.verify_library_pairing_ui().await {
                        let phase = if matches!(
                            error.code,
                            UiErrorCode::PermissionDenied | UiErrorCode::Unauthenticated
                        ) {
                            ConnectionPhase::Unauthorized
                        } else {
                            ConnectionPhase::Offline
                        };
                        return Ok(match work {
                            ConnectionWork::VerifyRoute {
                                route_generation, ..
                            }
                            | ConnectionWork::RunScopedRead {
                                route_generation, ..
                            } => ConnectionReply::RouteFailed {
                                route_generation,
                                phase,
                                error,
                            },
                            ConnectionWork::ReconcileCommand { command_id, .. } => {
                                ConnectionReply::CommandReconciled {
                                    command_id,
                                    settled: false,
                                }
                            }
                        });
                    }
                    let base_caps = coord.capabilities();
                    let tracked = coord.tracked_sync_records();
                    let reply = execute_connection_work(
                        &lib,
                        &bound_node_id,
                        &bound_workspace_id,
                        base_caps,
                        &tracked,
                        work,
                    )
                    .await;
                    Ok(reply)
                }
            },
        )?;
        let handle = Arc::new(TroveUiConnection {
            session,
            coordinator: self.coordinator.clone(),
        });
        self.registry.try_register_connection(&handle)?;
        Ok(handle)
    }

    /// Open a portable `TroveUiActivity` session.
    pub fn open_activity(
        &self,
        management_node_id: Option<String>,
        can_control_jobs: Option<bool>,
    ) -> Result<Arc<TroveUiActivity>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if let Some(node) = &management_node_id
            && node.contains('\0')
        {
            return Err(UiFfiError::invalid_input(
                "management_node_id must not contain NUL",
            ));
        }
        let (bound_node_id, initial_authority) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (_, _, mgmt_node) = state.effective_management(&self.node_id);
            let node = management_node_id
                .and_then(|s| {
                    let trimmed = s.trim();
                    (!trimmed.is_empty()).then(|| trimmed.to_owned())
                })
                .unwrap_or_else(|| mgmt_node.unwrap_or_else(|| self.node_id.clone()));
            let authority = state.authorize_target(&self.node_id, &node);
            (node, authority)
        };
        let effective_control = can_control_jobs
            .map(|requested| requested && initial_authority.is_some())
            .unwrap_or(initial_authority.is_some());
        let bound_authority = Mutex::new(effective_control.then_some(initial_authority).flatten());
        let core_lib = self.core_library.clone();
        let drv_coord = self.coordinator.clone();

        let initial = ActivitySession::new(bound_node_id.clone(), self.library.workspace_id())
            .with_management_control(effective_control);
        let session = UiSession::start_typed_from_store(
            Store::new(initial),
            |_: &ActivitySnapshot| 0,
            |meta, view, directives, session_id, old| {
                let items = directives.items();
                rows::Frame::from_typed_activity(meta, view, &items, session_id, old)
            },
            Delivery::HostClassified {
                generation: activity_host_generation,
                classify: trove_ui::classify_activity_work,
                reserve: ActivitySession::host_slots,
                reply_slots: ActivitySession::reply_slots,
                private_slots: |_| 0,
            },
            move |_id, work, _cancel| {
                let lib = core_lib.clone();
                let coord = drv_coord.clone();
                async move {
                    match work {
                        ActivityWork::CheckLocalFileVisibility {
                            run_command_id,
                            file_ids,
                            ..
                        } => {
                            if let Err(error) = coord.verify_library_pairing_ui().await {
                                return Ok(ActivityReply::Failed { error });
                            }
                            let visible_file_to_works =
                                check_local_files_visibility(&lib, file_ids).await;
                            Ok(ActivityReply::LocalFileVisibilityChecked {
                                run_command_id,
                                visible_file_to_works,
                            })
                        }
                        ActivityWork::ListJobs { .. }
                        | ActivityWork::StartWatchJobProgress { .. }
                        | ActivityWork::StopWatchJobProgress { .. }
                        | ActivityWork::ReadDurableJobState { .. }
                        | ActivityWork::ListJobTargets { .. }
                        | ActivityWork::PauseJob { .. }
                        | ActivityWork::ResumeJob { .. }
                        | ActivityWork::CancelJob { .. }
                        | ActivityWork::ListJobResults { .. } => {
                            Err(rust_state::ActorError::ExecutorStopped)
                        }
                    }
                }
            },
        )?;
        let handle = Arc::new(TroveUiActivity {
            session,
            coordinator: self.coordinator.clone(),
            bound_node_id,
            bound_authority,
            requested_can_control: Mutex::new(can_control_jobs),
            can_control: AtomicBool::new(effective_control),
            revoked_by_retarget: AtomicBool::new(false),
            closed_flag: AtomicBool::new(false),
        });
        self.registry.try_register_activity(&handle)?;
        Ok(handle)
    }

    /// Open a portable `TroveUiSubscriptions` session.
    pub fn open_subscriptions(
        &self,
        management_node_id: Option<String>,
        can_manage_subscriptions: Option<bool>,
    ) -> Result<Arc<TroveUiSubscriptions>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if let Some(node) = &management_node_id
            && node.contains('\0')
        {
            return Err(UiFfiError::invalid_input(
                "management_node_id must not contain NUL",
            ));
        }
        let (bound_node_id, initial_authority) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (_, _, mgmt_node) = state.effective_management(&self.node_id);
            let node = management_node_id
                .and_then(|s| {
                    let trimmed = s.trim();
                    (!trimmed.is_empty()).then(|| trimmed.to_owned())
                })
                .unwrap_or_else(|| mgmt_node.unwrap_or_else(|| self.node_id.clone()));
            let authority = state.authorize_target(&self.node_id, &node);
            (node, authority)
        };
        let effective_manage = can_manage_subscriptions
            .map(|requested| requested && initial_authority.is_some())
            .unwrap_or(initial_authority.is_some());
        let bound_authority = Mutex::new(effective_manage.then_some(initial_authority).flatten());
        let can_manage_flag = Arc::new(AtomicBool::new(effective_manage));
        let ser_can_manage = can_manage_flag.clone();
        let authority = ClaimAuthority::new();
        authority.set_privileged(effective_manage);
        let r3_meta = Arc::new(R3PrivateMeta::<
            SubscriptionCancelMeta,
            SubscriptionOpsExpected,
        >::new(authority.clone()));
        let ser_meta = r3_meta.clone();
        let obs_meta = r3_meta.clone();

        let initial = SubscriptionOps::new(bound_node_id.clone(), self.library.workspace_id());
        let session = UiSession::start_r3_private_host(
            Store::new(initial),
            |_: &SubscriptionOpsSnapshot| 0,
            r3_classify_subscription_work,
            authority,
            move |view, pending| {
                let directives = ser_meta.redacted_entries(pending);
                serialize_subscriptions_snapshot(
                    view,
                    &directives,
                    ser_can_manage.load(Ordering::Acquire),
                )
            },
            rows::Layout::Plain,
            move |frame, facts| {
                obs_meta.observe_commit(frame.pending, facts);
            },
        )?;
        let closed_flag = Arc::new(AtomicBool::new(false));
        let handle_dropped = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(R3PrivateHostDrain {
            label: "subscriptions",
            session: session.clone(),
            r3_meta: r3_meta.clone(),
            closed_flag: closed_flag.clone(),
            handle_dropped: handle_dropped.clone(),
            terminal: AtomicBool::new(false),
            close_intent: || SubscriptionOpsIntent::Close,
        });
        let handle = Arc::new(TroveUiSubscriptions {
            session,
            coordinator: self.coordinator.clone(),
            bound_node_id,
            bound_authority,
            requested_can_manage: can_manage_subscriptions,
            can_manage: can_manage_flag,
            revoked_by_retarget: AtomicBool::new(false),
            r3_meta,
            closed_flag,
            drain,
            clock: Arc::new(portable_unix_ms),
        });
        self.registry.try_register_subscriptions(&handle)?;
        Ok(handle)
    }

    /// Open a portable `TroveUiRoutes` session.
    pub fn open_routes(
        &self,
        management_node_id: Option<String>,
        can_manage_routes: Option<bool>,
    ) -> Result<Arc<TroveUiRoutes>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if let Some(node) = &management_node_id
            && node.contains('\0')
        {
            return Err(UiFfiError::invalid_input(
                "management_node_id must not contain NUL",
            ));
        }
        let (bound_node_id, initial_authority) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (_, _, mgmt_node) = state.effective_management(&self.node_id);
            let node = management_node_id
                .and_then(|s| {
                    let trimmed = s.trim();
                    (!trimmed.is_empty()).then(|| trimmed.to_owned())
                })
                .unwrap_or_else(|| mgmt_node.unwrap_or_else(|| self.node_id.clone()));
            let authority = state.authorize_target(&self.node_id, &node);
            (node, authority)
        };
        let effective_manage = can_manage_routes
            .map(|requested| requested && initial_authority.is_some())
            .unwrap_or(initial_authority.is_some());
        let bound_authority = Mutex::new(effective_manage.then_some(initial_authority).flatten());
        let can_manage_flag = Arc::new(AtomicBool::new(effective_manage));
        let ser_can_manage = can_manage_flag.clone();
        let workspace_id = self.library.workspace_id().to_owned();
        let ser_workspace_id = workspace_id.clone();
        let authority = ClaimAuthority::new();
        authority.set_privileged(effective_manage);
        let r3_meta = Arc::new(R3PrivateMeta::<RouteCancelMeta, RouteOpsExpected>::new(
            authority.clone(),
        ));
        let ser_meta = r3_meta.clone();
        let obs_meta = r3_meta.clone();

        let initial = RouteOps::for_workspace(bound_node_id.clone(), workspace_id);
        let session = UiSession::start_r3_private_host(
            Store::new(initial),
            |v: &RouteOpsSnapshot| v.catalog.generation,
            r3_classify_route_work,
            authority,
            move |view, pending| {
                let directives = ser_meta.redacted_entries(pending);
                serialize_routes_snapshot(
                    view,
                    &ser_workspace_id,
                    &directives,
                    ser_can_manage.load(Ordering::Acquire),
                )
            },
            rows::Layout::Plain,
            move |frame, facts| {
                obs_meta.observe_commit(frame.pending, facts);
            },
        )?;
        let closed_flag = Arc::new(AtomicBool::new(false));
        let handle_dropped = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(R3PrivateHostDrain {
            label: "routes",
            session: session.clone(),
            r3_meta: r3_meta.clone(),
            closed_flag: closed_flag.clone(),
            handle_dropped: handle_dropped.clone(),
            terminal: AtomicBool::new(false),
            close_intent: || RouteOpsIntent::Close,
        });
        let handle = Arc::new(TroveUiRoutes {
            session,
            coordinator: self.coordinator.clone(),
            bound_node_id,
            bound_authority,
            requested_can_manage: can_manage_routes,
            can_manage: can_manage_flag,
            revoked_by_retarget: AtomicBool::new(false),
            r3_meta,
            closed_flag,
            drain,
        });
        self.registry.try_register_routes(&handle)?;
        Ok(handle)
    }

    /// Resolve any view reference (persisted UUID or canonical built-in sidebar alias).
    pub async fn resolve_view_reference_json(
        &self,
        view_ref: String,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        let resolved = self.coordinator.resolve_view_for_host(&view_ref).await?;
        let wire = ResolvedViewReferenceWire {
            view_id: resolved.view_id,
            persisted_item_id: resolved.persisted_item_id,
            definition_version: resolved.definition_version,
            spec: resolved.spec,
        };
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Resolve a full Rust-backed `MediaSequenceWindow` + anchored `(group_index, member_index)`.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_media_sequence_json(
        &self,
        session_id: String,
        query_generation: u64,
        source_json: String,
        anchor_row_id: Option<String>,
        anchor_member_index: Option<u32>,
        anchor_file_id: Option<String>,
        page_limit: Option<u32>,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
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
        let wire = ResolvedMediaSequenceWire {
            window: resolved.window,
            group_index: resolved.group_index,
            member_index: resolved.member_index,
        };
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Resolve a `MediaSequenceWindow` and immediately open it in `stage`.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_media_sequence(
        &self,
        stage: Arc<TroveUiMediaStage>,
        session_id: String,
        query_generation: u64,
        source_json: String,
        anchor_row_id: Option<String>,
        anchor_member_index: Option<u32>,
        anchor_file_id: Option<String>,
        page_limit: Option<u32>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        stage
            .open_media_sequence(
                session_id,
                query_generation,
                source_json,
                anchor_row_id,
                anchor_member_index,
                anchor_file_id,
                page_limit,
            )
            .await
    }

    /// Resolve a `MediaSequenceWindow` directly from an active `TroveUiView` and open it in `stage`.
    pub async fn open_media_sequence_from_view(
        &self,
        stage: Arc<TroveUiMediaStage>,
        view: Arc<TroveUiView>,
        anchor_row_id: Option<String>,
        anchor_member_index: Option<u32>,
        anchor_file_id: Option<String>,
        page_limit: Option<u32>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        let (session_id, query_generation, source) = view.media_sequence_source()?;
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
        stage.sequence_page_limit.store(limit, Ordering::Release);
        stage
            .session
            .dispatch(MediaStageIntent::OpenPagedSequence {
                window: Box::new(resolved.window),
                group_index: resolved.group_index,
                member_index: resolved.member_index,
            })
            .await
    }

    /// Return the live dual-target routing & authorization status JSON.
    pub fn target_status_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.target_status_json()
    }

    /// Attach a distinct paired remote sync `TroveLibrary` independently from this app's primary Library.
    pub async fn attach_remote_sync_library(
        &self,
        remote_node_id: String,
        remote_library: Arc<TroveLibrary>,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let remote_node = remote_node_id.trim();
        if remote_node.is_empty() || remote_node.contains('\0') {
            return Err(UiFfiError::invalid_input(
                "remote_node_id must be non-empty and valid",
            ));
        }
        if remote_node == self.node_id.trim() || self.library.same_backing_target(&remote_library) {
            return Err(UiFfiError::FailedPrecondition {
                message: "remote sync peer must have a distinct node_id and backing library target"
                    .into(),
            });
        }
        if remote_library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        if remote_library.workspace_id() != self.library.workspace_id() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "remote sync workspace '{}' does not match local workspace '{}'",
                    remote_library.workspace_id(),
                    self.library.workspace_id()
                ),
            });
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        remote_library.verify_pairing_live().await?;
        let (remote_core, independent_client) = remote_library.core_library();
        let (previous_client, status_json) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let prev = state.remote_sync.replace(RemoteSyncPeer {
                node_id: remote_node.to_owned(),
                library: remote_library,
                core_library: Arc::new(remote_core),
                client: independent_client,
            });
            let status_json = state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?;
            (prev.and_then(|p| p.client), status_json)
        };
        if let Some(client) = previous_client {
            client.close().await;
        }
        self.coordinator.broadcast_capabilities().await;
        Ok(status_json)
    }

    /// Detach any configured remote sync peer without disturbing local library browsing or writes.
    pub async fn detach_remote_sync_library(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let (previous_client, status_json) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let prev = state.remote_sync.take();
            let status_json = state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?;
            (prev.and_then(|p| p.client), status_json)
        };
        if let Some(client) = previous_client {
            client.close().await;
        }
        self.coordinator.broadcast_capabilities().await;
        Ok(status_json)
    }

    /// Update explicit local/remote management authorization state and broadcast live updates.
    pub async fn set_management_authorization(
        &self,
        local_management: bool,
        remote_management: bool,
        management_node_id: Option<String>,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let normalized_mgmt_node = management_node_id.and_then(|s| {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        });
        #[cfg(unix)]
        let mut to_close: Vec<Arc<TroveUiPortableManagement>> = Vec::new();
        #[cfg(unix)]
        let mut imports_to_close = None;
        let status_json = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.explicit_local_mgmt = Some(local_management);
            state.explicit_remote_mgmt = Some(remote_management);
            #[cfg(unix)]
            {
                if (!local_management || !remote_management)
                    && let Some(session) = state.live_imports.upgrade()
                {
                    session.revoke();
                    imports_to_close = Some(session);
                }
                let disabled_ids: Vec<u64> = state
                    .live_managements
                    .iter()
                    .filter(|(_, r)| {
                        (!r.is_remote && !local_management) || (r.is_remote && !remote_management)
                    })
                    .map(|(id, _)| *id)
                    .collect();
                for id in disabled_ids {
                    if let Some(record) = state.live_managements.remove(&id)
                        && let Some(handle) = record.handle.upgrade()
                    {
                        to_close.push(handle);
                    }
                }
            }
            state.explicit_mgmt_node_id = if local_management || remote_management {
                normalized_mgmt_node
                    .or_else(|| state.explicit_mgmt_node_id.clone())
                    .or_else(|| local_management.then(|| self.node_id.clone()))
            } else {
                None
            };
            state.bump_management_authority_epoch();
            state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?
        };
        #[cfg(unix)]
        if let Some(session) = imports_to_close {
            session.close().await;
        }
        #[cfg(unix)]
        let media_close = if !local_management {
            self.revoke_online_media().await
        } else {
            Ok(())
        };
        #[cfg(unix)]
        for handle in to_close {
            handle.revoke_authorization();
            let _ = handle.close().await;
        }
        self.coordinator.broadcast_capabilities_and_editors().await;
        #[cfg(unix)]
        media_close?;
        Ok(status_json)
    }

    /// Enforce or lift a read-only ceiling across this `TroveUiApp`.
    pub async fn set_read_only_ceiling(&self, read_only: bool) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let status_json = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.read_only_ceiling != read_only {
                state.read_only_ceiling = read_only;
                state.bump_management_authority_epoch();
            }
            state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?
        };
        #[cfg(unix)]
        let media_close = if read_only {
            self.revoke_online_media().await
        } else {
            Ok(())
        };
        for view in self.registry.live_views() {
            let _ = view.sync_live_permissions().await;
        }
        if let Some(ac) = self.registry.live_action_center() {
            let _ = ac
                .session
                .dispatch(ActionIntent::SetReadOnlyCeiling { read_only })
                .await;
        }
        self.coordinator.broadcast_capabilities_and_editors().await;
        #[cfg(unix)]
        media_close?;
        Ok(status_json)
    }

    /// Update whether this `TroveUiApp` holds view-definition write authorization.
    pub async fn set_write_authorization(
        &self,
        can_write_views: bool,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let status_json = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.can_write_views = can_write_views;
            state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?
        };
        #[cfg(unix)]
        let media_close = if !can_write_views {
            self.revoke_online_media().await
        } else {
            Ok(())
        };
        for view in self.registry.live_views() {
            view.requested_write_authorization
                .store(can_write_views, Ordering::Release);
            let _ = view.sync_live_permissions().await;
        }
        for coord in self.registry.live_coordinators() {
            coord.sync_live_permissions().await;
        }
        self.coordinator.broadcast_editor_permissions().await;
        #[cfg(unix)]
        media_close?;
        Ok(status_json)
    }

    /// Resume a paused management job by `run_command_id`.
    pub async fn resume_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        if let Some(mgmt) = self.registry.live_portable_managements().into_iter().last() {
            let intent_json = serde_json::to_string(&ActivityIntent::ResumeJob { run_command_id })
                .map_err(UiFfiError::serialization)?;
            let snapshot_json = mgmt.dispatch_activity_json(intent_json).await?;
            return Ok(UiSnapshotEnvelope {
                instance_id: mgmt.instance_id().to_owned(),
                decision_json: None,
                sequence: 0,
                view_revision: 0,
                pending_revision: 0,
                event_cursor: 0,
                revision: 0,
                generation: 0,
                json: snapshot_json,
            });
        }
        if let Some(activity) = self.registry.live_activities().into_iter().last() {
            return activity.resume_job(run_command_id).await;
        }
        Err(UiFfiError::FailedPrecondition {
            message: "no active management or activity session attached".into(),
        })
    }

    /// Return combined builtin + persisted `trove:view` specs JSON.
    pub async fn list_views_json(&self) -> Result<String, UiFfiError> {
        let guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        let library = self.core_library.clone();
        let task = rust_runtime::spawn(async move {
            let _guard = guard;
            Box::pin(ViewListEnvelope::load(&library)).await
        });
        let _cancel = task.cancellation_token().drop_guard();
        task.wait().await.map_err(|_| UiFfiError::Internal {
            message: "view list task stopped".into(),
        })?
    }

    /// Query `CatalogSearch/Readiness` over the active library connection and return JSON.
    pub async fn search_readiness_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        let readiness = self
            .core_library
            .catalog()
            .search_readiness()
            .await
            .map_err(UiFfiError::from)?;
        serde_json::to_string(&readiness).map_err(UiFfiError::serialization)
    }

    /// Build and dispatch a row-level `available_actions` command from `view`.
    pub async fn dispatch_view_row_action(
        &self,
        view: Arc<TroveUiView>,
        target: UiRowActionTarget,
        action_key: String,
        command_id: String,
        payload_json: Option<String>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let ac = self.open_action_center().await?;
        ac.dispatch_view_row_action(view, target, action_key, command_id, payload_json)
            .await
    }

    /// Stable, opaque partition for host persistence.
    pub fn save_as_library_identity(&self) -> String {
        self.coordinator.library_identity.clone()
    }

    /// Deprecated transitional UniFFI shim — scheduled for atomic deletion in Barrier B2.
    pub fn export_pending_save_as_ledger_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_app_operation()?;
        self.coordinator.save_as_ledger.export_json(
            &self.coordinator.library_identity,
            &self.coordinator.workspace_id,
        )
    }

    /// Deprecated transitional UniFFI shim — scheduled for atomic deletion in Barrier B2.
    pub fn restore_pending_save_as_ledger_json(
        &self,
        ledger_json: String,
    ) -> Result<(), UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.save_as_ledger.restore_json(
            &self.coordinator.library_identity,
            &self.coordinator.workspace_id,
            &ledger_json,
        )
    }

    /// Open any fixed-version file Item directly via the underlying `TroveLibrary::open_media_target`.
    pub async fn open_media_target(
        &self,
        target: LibraryMediaOpenTarget,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(LibraryError::Closed);
        }
        self.library.open_media_target(target).await
    }

    /// Return any unsettled claimed management tasks retained by `TroveUiApp`.
    pub fn unsettled_management_tasks_json(&self) -> Result<String, UiFfiError> {
        #[derive(Serialize)]
        struct UnsettledTaskWire {
            domain: String,
            #[serde(with = "trove_ui::u64_decimal_serde")]
            task_id: u64,
        }
        let items: Vec<UnsettledTaskWire> = self
            .registry
            .unsettled_retained_tasks()
            .into_iter()
            .map(|(domain, task_id)| UnsettledTaskWire { domain, task_id })
            .collect();
        serde_json::to_string(&items).map_err(UiFfiError::serialization)
    }

    /// Acknowledge host-side cancellation of a claimed management task retained in `ChildRegistry`.
    pub fn acknowledge_retained_management_cancellation(
        &self,
        domain: String,
        task_id: u64,
    ) -> Result<bool, UiFfiError> {
        self.registry.acknowledge_retained_task(&domain, task_id)
    }

    /// Gracefully and idempotently drain all active child UI sessions (including watch tasks,
    /// durable SQLite/OPFS journal flushes, and SQLite/OPFS handle shutdown).
    pub async fn close(&self) -> UiCloseReport {
        let mut rx = {
            let mut slot = self
                .close_report
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(existing) = slot.as_ref() {
                existing.clone()
            } else {
                self.closed.store(true, Ordering::Release);
                self.registry.mark_closing();
                let (tx, rx) = watch::channel(None);
                *slot = Some(rx.clone());
                let registry = self.registry.clone();
                let coordinator = self.coordinator.clone();
                let ui_client = self.ui_client.clone();
                let command_store = self.command_store.clone();
                let workspace_files = self.workspace_files.clone();
                let retained_action_center = self.retained_action_center.clone();
                #[cfg(unix)]
                let online_media = self.online_media.clone();
                let handle = rust_runtime::spawn(async move {
                    registry.wait_factories_drained().await;
                    let mut errors = Vec::new();
                    #[cfg(unix)]
                    if let Some(browser) = online_media.lock().await.take()
                        && !browser.drain().await
                    {
                        errors.push("media cleanup failed".into());
                    }
                    let mut live_children = registry.take_all_for_close();
                    if let Some(ac) = retained_action_center
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .take()
                    {
                        let erased: Arc<dyn ClosableSession> = ac;
                        push_unique_session(&mut live_children, erased);
                    }
                    let child_reports =
                        join_all(live_children.iter().map(|c| c.close_erased())).await;
                    for report in child_reports {
                        if !report.clean {
                            errors.extend(report.errors);
                        }
                    }
                    loop {
                        let orphans = registry.take_orphans();
                        if orphans.is_empty() {
                            break;
                        }
                        let orphan_reports =
                            join_all(orphans.iter().map(|c| c.close_erased())).await;
                        for report in orphan_reports {
                            if !report.clean {
                                errors.extend(report.errors);
                            }
                        }
                    }
                    for err in command_store.take_journal_errors() {
                        if !errors.contains(&err) {
                            errors.push(err);
                        }
                    }
                    for err in workspace_files.close_all().await {
                        if !errors.contains(&err) {
                            errors.push(err);
                        }
                    }
                    if let Err(err) = command_store.close().await {
                        errors.push(format!("command journal close failed: {err}"));
                    }
                    coordinator.close_remote_sync().await;
                    if let Some(client) = ui_client.lock().await.take() {
                        client.close().await;
                    }
                    let report = UiCloseReport {
                        clean: errors.is_empty(),
                        errors,
                    };
                    let _ = tx.send(Some(report));
                });
                drop(handle);
                rx
            }
        };

        loop {
            if let Some(report) = rx.borrow().clone() {
                return report;
            }
            if rx.changed().await.is_err() {
                return rx.borrow().clone().unwrap_or(UiCloseReport {
                    clean: false,
                    errors: vec!["application close task terminated unexpectedly".into()],
                });
            }
        }
    }
}

/// Pure-Rust single-root coordinator lifecycle hooks and storage inspection helpers (non-UniFFI).
impl TroveUiApp {
    /// Return the stable workspace-instance key governing this app's single coordinator root slot.
    pub fn coordinator_workspace_key(&self) -> String {
        format!(
            "{}:{}",
            self.coordinator.library_identity, self.coordinator.workspace_id
        )
    }

    /// Inspect the current factory root state machine phase for this app's workspace instance.
    pub fn coordinator_root_phase(&self) -> registry::CoordinatorRootPhase {
        self.registry
            .coordinator_root_phase(&self.coordinator_workspace_key())
    }

    /// Expose the root registry's `register_closing` hook for `TroveUiCoordinatorHandle::close()`.
    pub fn register_coordinator_closing(&self, instance_id: &str) -> Result<(), UiFfiError> {
        self.registry
            .register_coordinator_closing(&self.coordinator_workspace_key(), instance_id)
    }

    /// Expose the root registry's `mark_closed` hook for `TroveUiCoordinatorHandle::close()`.
    pub fn mark_coordinator_closed(&self, instance_id: &str) -> Result<(), UiFfiError> {
        self.registry
            .mark_coordinator_closed(&self.coordinator_workspace_key(), instance_id)
    }

    /// Drive the active coordinator root through `Active -> Closing -> CloseBarrier -> Closed`.
    pub async fn close_active_coordinator(&self) -> Option<UiCloseReport> {
        let workspace_key = self.coordinator_workspace_key();
        let (hook, coord) = self.registry.active_coordinator_hook(&workspace_key)?;
        let _ = hook.register_closing();
        let report = coord.close().await;
        let _ = hook.mark_closed();
        Some(report)
    }

    /// Return the underlying SQLite / OPFS-SQLite storage port if active (non-UniFFI helper).
    pub fn sqlite_journal_storage_port(&self) -> Option<Arc<SqliteJournalStoragePort>> {
        self.command_store.sqlite_port()
    }

    /// Return the most recent journal persistence/settlement error recorded on this app.
    pub fn last_journal_error(&self) -> Option<UiError> {
        self.command_store.last_journal_error()
    }
}

#[cfg(unix)]
#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveUiApp {
    /// Open a unified `TroveUiPortableManagement` session backed directly by a local daemon
    /// `management.sock` Connect RPC transport (`ManagementTransportKind::UnixUds`).
    pub fn open_portable_management_unix(
        &self,
        management_sock: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if !crate::library::valid_scope_pub(&workspace_id) {
            return Err(UiFfiError::invalid_input("invalid workspace_id"));
        }
        if workspace_id != self.library.workspace_id() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "management workspace_id '{workspace_id}' does not match connected library workspace '{}'",
                    self.library.workspace_id()
                ),
            });
        }
        let (mut caps, read_only) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_local_mgmt == Some(false) {
                return Err(UiFfiError::PermissionDenied {
                    message: "local management authorization is explicitly disabled".into(),
                });
            }
            (
                state.capabilities(&self.node_id, self.coordinator.library_is_remote),
                state.read_only_ceiling,
            )
        };
        caps.local_management = !read_only;
        caps.remote_management = false;
        let (client_handle, backend) =
            crate::library::daemon::unix_management_client(&management_sock)?;
        let handle_id = self.coordinator.next_management_handle_id();
        let on_close_coord = self.coordinator.clone();
        let on_close: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            {
                let mut state = on_close_coord
                    .target_state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner());
                state.live_managements.remove(&handle_id);
                state.bump_management_authority_epoch();
            }
            if tokio::runtime::Handle::try_current().is_ok() {
                let broadcast_coord = on_close_coord.clone();
                let _ = rust_runtime::spawn(async move {
                    broadcast_coord.broadcast_capabilities_and_editors().await;
                });
            }
        });
        let authority = if self.library.matches_management_socket(&management_sock) {
            portable_management::native_transport::ProgressAuthority::Local(self.library.clone())
        } else {
            portable_management::native_transport::ProgressAuthority::Independent
        };
        let guarded_backend = Arc::new(
            portable_management::native_transport::LivePairingManagementBackend {
                inner: Arc::new(backend),
                authority,
            },
        );
        let core = trove_ui::PortableManagementCore::start_with_backend(
            self.node_id.clone(),
            workspace_id,
            caps,
            trove_ui::ManagementTransportKind::UnixUds,
            guarded_backend,
            Some(self.core_library.clone()),
            Arc::new(trove_management::runtime_unix_ms),
        )?;
        let handle = TroveUiPortableManagement::from_core_unix(
            core,
            self.coordinator.clone(),
            self.node_id.clone(),
            None,
            None,
            Some(client_handle),
            Some(on_close),
        );
        self.registry.try_register_portable_management(&handle)?;
        let (denied_after_connect, live_auth) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_local_mgmt == Some(false) {
                (true, None)
            } else {
                state.live_managements.insert(
                    handle_id,
                    LiveManagementRecord {
                        is_remote: false,
                        node_id: self.node_id.clone(),
                        handle: Arc::downgrade(&handle),
                    },
                );
                state.bump_management_authority_epoch();
                let auth = state.authorize_target(&self.node_id, &self.node_id);
                (false, auth)
            }
        };
        if denied_after_connect {
            if tokio::runtime::Handle::try_current().is_ok() {
                let to_close = handle.clone();
                let _ = rust_runtime::spawn(async move {
                    let _ = to_close.close().await;
                });
            }
            return Err(UiFfiError::PermissionDenied {
                message: "local management authorization is explicitly disabled".into(),
            });
        }
        handle.refresh_bound_authority(live_auth);
        let _ = handle.sync_live_capabilities_sync();
        if tokio::runtime::Handle::try_current().is_ok() {
            let broadcast_coord = self.coordinator.clone();
            let _ = rust_runtime::spawn(async move {
                broadcast_coord.broadcast_capabilities_and_editors().await;
            });
        }
        Ok(handle)
    }

    /// Open a unified `TroveUiPortableManagement` session over an active direct paired HTTPS
    /// Library connection using an explicit separate NAS management authorization token.
    pub fn open_portable_management_paired(
        &self,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let handle = self.open_portable_management_paired_inner(
            self.node_id.clone(),
            self.library.clone(),
            management_token,
            workspace_id,
        )?;
        if tokio::runtime::Handle::try_current().is_ok() {
            let paired_lib = self.library.clone();
            let weak_handle = Arc::downgrade(&handle);
            let _ = rust_runtime::spawn(async move {
                if paired_lib.verify_pairing_live().await.is_err()
                    && let Some(h) = weak_handle.upgrade()
                {
                    h.revoke_authorization();
                    let _ = h.close().await;
                }
            });
        }
        Ok(handle)
    }

    /// Open a unified `TroveUiPortableManagement` session targeting a separate paired HTTPS
    /// `TroveLibrary` independently of this app's local Library.
    pub async fn open_portable_management_paired_library(
        &self,
        management_node_id: String,
        paired_library: Arc<TroveLibrary>,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if management_node_id.trim().is_empty() || management_node_id.contains('\0') {
            return Err(UiFfiError::invalid_input(
                "management_node_id must be non-empty and valid",
            ));
        }
        if paired_library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        paired_library.verify_pairing_live().await?;
        self.open_portable_management_paired_inner(
            management_node_id.trim().to_owned(),
            paired_library,
            management_token,
            workspace_id,
        )
    }
}

#[cfg(unix)]
impl TroveUiApp {
    fn open_portable_management_paired_inner(
        &self,
        management_node_id: String,
        paired_library: Arc<TroveLibrary>,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if !crate::library::valid_scope_pub(&workspace_id) || management_token.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "invalid workspace_id or management_token",
            ));
        }
        let (mut caps, read_only) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_remote_mgmt == Some(false) {
                return Err(UiFfiError::PermissionDenied {
                    message: "remote management authorization is explicitly disabled".into(),
                });
            }
            (
                state.capabilities(&self.node_id, self.coordinator.library_is_remote),
                state.read_only_ceiling,
            )
        };
        caps.local_management = false;
        caps.remote_management = !read_only;
        if workspace_id != self.library.workspace_id()
            || workspace_id != paired_library.workspace_id()
        {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "management workspace_id '{workspace_id}' does not match connected library workspace '{}'",
                    self.library.workspace_id()
                ),
            });
        }
        let backend = trove_host::browser_capture::paired_management_client(
            paired_library.client(),
            &management_token,
        )
        .map_err(|_| {
            UiFfiError::invalid_input(
                "paired management requires a direct authenticated HTTPS connection and distinct management token",
            )
        })?;
        let handle_id = self.coordinator.next_management_handle_id();
        let on_close_coord = self.coordinator.clone();
        let on_close: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            {
                let mut state = on_close_coord
                    .target_state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner());
                state.live_managements.remove(&handle_id);
                state.bump_management_authority_epoch();
            }
            if tokio::runtime::Handle::try_current().is_ok() {
                let broadcast_coord = on_close_coord.clone();
                let _ = rust_runtime::spawn(async move {
                    broadcast_coord.broadcast_capabilities_and_editors().await;
                });
            }
        });
        let guarded_backend = Arc::new(
            portable_management::native_transport::LivePairingManagementBackend {
                inner: Arc::new(backend),
                authority: portable_management::native_transport::ProgressAuthority::Paired(
                    paired_library.clone(),
                    management_token.into(),
                ),
            },
        );
        let core = trove_ui::PortableManagementCore::start_with_backend(
            management_node_id.clone(),
            workspace_id,
            caps,
            trove_ui::ManagementTransportKind::HttpsConnect,
            guarded_backend,
            Some(self.core_library.clone()),
            Arc::new(trove_management::runtime_unix_ms),
        )?;
        let handle = TroveUiPortableManagement::from_core_unix(
            core,
            self.coordinator.clone(),
            management_node_id.clone(),
            None,
            Some(paired_library),
            None,
            Some(on_close),
        );
        self.registry.try_register_portable_management(&handle)?;
        let (denied_after_connect, live_auth) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_remote_mgmt == Some(false) {
                (true, None)
            } else {
                state.live_managements.insert(
                    handle_id,
                    LiveManagementRecord {
                        is_remote: true,
                        node_id: management_node_id.clone(),
                        handle: Arc::downgrade(&handle),
                    },
                );
                state.bump_management_authority_epoch();
                let auth = state.authorize_target(&self.node_id, &management_node_id);
                (false, auth)
            }
        };
        if denied_after_connect {
            if tokio::runtime::Handle::try_current().is_ok() {
                let to_close = handle.clone();
                let _ = rust_runtime::spawn(async move {
                    let _ = to_close.close().await;
                });
            }
            return Err(UiFfiError::PermissionDenied {
                message: "remote management authorization is explicitly disabled".into(),
            });
        }
        handle.refresh_bound_authority(live_auth);
        let _ = handle.sync_live_capabilities_sync();
        if tokio::runtime::Handle::try_current().is_ok() {
            let broadcast_coord = self.coordinator.clone();
            let _ = rust_runtime::spawn(async move {
                broadcast_coord.broadcast_capabilities_and_editors().await;
            });
        }
        Ok(handle)
    }
}

impl TroveUiApp {
    async fn open_batch_view_inner(
        &self,
        session_id: String,
        spec: ViewSpec,
        ctx: BatchViewOpenContext,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let view_id = format!("batch:{}", ctx.run_command_id);
        let handle = self
            .open_view_session(session_id, view_id, spec, None, Some(ctx), None)
            .await?;
        let _ = handle
            .session
            .dispatch(ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .await?;
        Ok(handle)
    }

    async fn open_view_session(
        &self,
        session_id: String,
        view_id: String,
        spec: ViewSpec,
        definition_version: Option<ItemVersion>,
        batch_context: Option<BatchViewOpenContext>,
        canonical_alias: Option<BuiltinViewAlias>,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let initial_view_id = view_id.clone();
        let effective_spec = Arc::new(Mutex::new(spec.clone()));
        let directory_mount: Arc<Mutex<Option<DirectoryMountContext>>> = Arc::new(Mutex::new(None));
        let mut initial = ViewSession::new(session_id.clone(), view_id, spec)
            .with_definition_version(definition_version)
            .with_read_only_ceiling(self.coordinator.read_only_ceiling())
            .with_write_views(self.coordinator.can_write_views());
        if let Some(ctx) = batch_context {
            initial = initial.with_batch_context(ctx);
        }

        let driver_lib = self.core_library.clone();
        let drv_spec = effective_spec.clone();
        let drv_mount = directory_mount.clone();
        let drv_coord = self.coordinator.clone();
        let drv_session_id = session_id.clone();
        let drv_view_id = initial_view_id.clone();

        let view_clock = MonotonicClock::default();
        let drv_clock = view_clock.clone();

        let session = Arc::new(UiSession::start_typed_from_store_with_clock(
            Store::new(initial),
            view_clock,
            |v: &ViewSnapshot| v.generation,
            |meta, view, _directives, session_id, old| {
                rows::Frame::from_typed_view(meta, view, session_id, old)
            },
            Delivery::Internal,
            move |_id, work, cancel| {
                let lib = driver_lib.clone();
                let spec_slot = drv_spec.clone();
                let mount_slot = drv_mount.clone();
                let coord = drv_coord.clone();
                let clock = drv_clock.clone();
                let src_session_id = drv_session_id.clone();
                let src_view_id = drv_view_id.clone();
                if let ViewWork::QueryPage { ref spec, .. } = work {
                    *spec_slot.lock().unwrap_or_else(|err| err.into_inner()) = (**spec).clone();
                }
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
                            Err(rust_state::ActorError::Cancelled)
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
                    let reply = execute_view_work(&lib, work).await;
                    match &reply {
                        ViewReply::PageLoaded {
                            directory_mount: Some(mount),
                            ..
                        } => {
                            *mount_slot.lock().unwrap_or_else(|err| err.into_inner()) =
                                Some((**mount).clone());
                        }
                        ViewReply::ReRandomized {
                            command_id,
                            persisted_view_id,
                            updated_spec,
                            rerandomized_scope,
                            new_version,
                            ..
                        } => {
                            *spec_slot.lock().unwrap_or_else(|err| err.into_inner()) =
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
                        _ => {}
                    }
                    Ok(reply)
                }
            },
        )?);

        let watch_cancel = CancellationToken::new();
        let watch_stop = watch_cancel.clone();
        let watch_session = session.clone();
        let watch_coord = self.coordinator.clone();
        let mut watch_stream = self.core_library.watch();
        let watch_task = rust_runtime::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = watch_stop.cancelled() => break,
                    item = watch_stream.next() => match item {
                        Some(Ok(space_state)) => {
                            if let Err(error) = watch_coord.verify_library_pairing_ui().await {
                                let _ = watch_session
                                    .dispatch(ViewIntent::RevokeAuthorization {
                                        reason: error.message,
                                    })
                                    .await;
                                break;
                            }
                            let new_version = ItemReadVersion::from(&space_state);
                            if watch_session
                                .dispatch(ViewIntent::ExternalChangeObserved { new_version })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        Some(Err(_)) => continue,
                        None => break,
                    }
                }
            }
        });

        let handle = Arc::new(TroveUiView {
            session,
            coordinator: self.coordinator.clone(),
            effective_spec,
            directory_mount,
            viewport_anchor: Mutex::new(None),
            requested_read_only: AtomicBool::new(false),
            requested_write_authorization: AtomicBool::new(self.coordinator.can_write_views()),
            canonical_alias,
            watch_cancel,
            watch_task: Arc::new(Mutex::new(Some(watch_task))),
        });
        self.registry
            .register_view_async(session_id, &handle)
            .await?;
        Ok(handle)
    }
}
