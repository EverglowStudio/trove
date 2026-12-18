//! UniFFI-exported `trove-ui` session handles and live driver bindings.
//!
//! Exposes `trove-ui`'s real `rust-state` state machines and live `trove_core::library::Library` /
//! `trove_management` drivers across Swift (Mac Catalyst / iOS) and WASM hosts while keeping
//! business state, optimistic concurrency, cancellation, persistence, and close drains in Rust.

#[cfg(unix)]
mod management;
mod session;

use futures::{StreamExt, future::join_all};
use rust_runtime::{BoxFuture, BoxStream, CancellationToken, TaskHandle};
use serde::Serialize;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use trove_core::library::{
    ItemReadVersion, Library,
    views::{
        ViewRecord, ViewSpec,
        presets::{AppBuiltinMountRefs, AppBuiltinViewPreset, app_builtin_views_with_refs},
    },
};
use trove_ui::{
    ActionCenter, ActionCenterSnapshot, ActionIntent, Capabilities, CommandPersistenceStore,
    ConnectionIntent, ConnectionPhase, ConnectionReply, ConnectionSession, ConnectionSnapshot,
    ConnectionWork, EditorPermissions, InMemoryCommandStore, InspectorIntent, InspectorSession,
    InspectorSnapshot, LayoutChrome, MediaStageClosePhase, MediaStageIntent, MediaStageReply,
    MediaStageSession, MediaStageSnapshot, MediaStageWork, OutputLease, Rect, ResourceBudget,
    ThumbnailIntent, ThumbnailKey, ThumbnailReply, ThumbnailWindowSession,
    ThumbnailWindowSnapshot, ThumbnailWork, UiError,
    UiErrorCode, ViewEditorIntent, ViewEditorSession, ViewEditorSnapshot, ViewIntent, ViewSession,
    ViewSnapshot, WorkspaceIntent, WorkspaceReply, WorkspaceSession, WorkspaceSnapshot,
    WorkspaceWork, compute_layout_with_stacks,
    driver::{
        execute_action_work_with_store, execute_inspector_work, execute_view_editor_work,
        execute_view_work, read_consistent_view_record,
    },
};
use weft_core::{ConnectError, ErrorCode, client::Client};

use crate::library::{LibraryError, LibraryMediaOpenTarget, TroveLibrary, TroveLibraryMedia};
use session::{ClosableSession, FactSession, WorkFactMode};

/// Maximum persisted `trove:view` records loaded when enumerating sidebar/editor views.
const MAX_LISTED_VIEWS: usize = 512;

/// Typed FFI error boundary for all `trove-ui` sessions and application factory methods.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum UiFfiError {
    #[error("invalid input: {message}")]
    InvalidInput { message: String },
    #[error("not found: {message}")]
    NotFound { message: String },
    #[error("permission denied: {message}")]
    PermissionDenied { message: String },
    #[error("unauthenticated: {message}")]
    Unauthenticated { message: String },
    #[error("conflict: {message}")]
    Conflict { message: String },
    #[error("version changed: {message}")]
    VersionChanged { message: String },
    #[error("failed precondition: {message}")]
    FailedPrecondition { message: String },
    #[error("unavailable: {message}")]
    Unavailable { message: String },
    #[error("unsupported: {message}")]
    Unsupported { message: String },
    #[error("session is closed")]
    Closed,
    #[error("serialization failed: {message}")]
    Serialization { message: String },
    #[error("internal error: {message}")]
    Internal { message: String },
}

impl UiFfiError {
    fn invalid_input(message: impl Into<String>) -> Self {
        Self::InvalidInput {
            message: message.into(),
        }
    }

    fn invalid_json(error: serde_json::Error) -> Self {
        Self::InvalidInput {
            message: format!("invalid JSON payload: {error}"),
        }
    }

    fn serialization(error: serde_json::Error) -> Self {
        Self::Serialization {
            message: error.to_string(),
        }
    }
}

impl From<UiError> for UiFfiError {
    fn from(error: UiError) -> Self {
        match error.code {
            UiErrorCode::InvalidArgument => Self::InvalidInput {
                message: error.message,
            },
            UiErrorCode::NotFound => Self::NotFound {
                message: error.message,
            },
            UiErrorCode::PermissionDenied => Self::PermissionDenied {
                message: error.message,
            },
            UiErrorCode::Unauthenticated => Self::Unauthenticated {
                message: error.message,
            },
            UiErrorCode::Conflict => Self::Conflict {
                message: error.message,
            },
            UiErrorCode::VersionChanged => Self::VersionChanged {
                message: error.message,
            },
            UiErrorCode::FailedPrecondition => Self::FailedPrecondition {
                message: error.message,
            },
            UiErrorCode::Unavailable
            | UiErrorCode::DeadlineExceeded
            | UiErrorCode::ResourceExhausted
            | UiErrorCode::OutcomeUnknown => Self::Unavailable {
                message: error.message,
            },
            UiErrorCode::Unsupported => Self::Unsupported {
                message: error.message,
            },
            UiErrorCode::Closed => Self::Closed,
            UiErrorCode::Cancelled | UiErrorCode::Internal => Self::Internal {
                message: error.message,
            },
        }
    }
}

impl From<ConnectError> for UiFfiError {
    fn from(error: ConnectError) -> Self {
        Self::from(UiError::from(error))
    }
}

impl From<rust_state::ActorError> for UiFfiError {
    fn from(error: rust_state::ActorError) -> Self {
        match error {
            rust_state::ActorError::Closed => Self::Closed,
            other => Self::Internal {
                message: other.to_string(),
            },
        }
    }
}

impl From<LibraryError> for UiFfiError {
    fn from(error: LibraryError) -> Self {
        match error {
            LibraryError::Closed => Self::Closed,
            LibraryError::InvalidInput => Self::InvalidInput {
                message: error.to_string(),
            },
            LibraryError::NotFound => Self::NotFound {
                message: error.to_string(),
            },
            LibraryError::PermissionDenied => Self::PermissionDenied {
                message: error.to_string(),
            },
            LibraryError::VersionChanged => Self::VersionChanged {
                message: error.to_string(),
            },
            LibraryError::Unavailable => Self::Unavailable {
                message: error.to_string(),
            },
            LibraryError::Unsupported => Self::Unsupported {
                message: error.to_string(),
            },
            other => Self::Internal {
                message: other.to_string(),
            },
        }
    }
}

/// Monotonic snapshot envelope delivered synchronously via `snapshot()` / `dispatch_json()`
/// and asynchronously via `states()`.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiSnapshotEnvelope {
    pub revision: u64,
    pub generation: u64,
    pub json: String,
}

/// Typed business fact (or ordered host work directive) delivered via `facts()`.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiFactEvent {
    pub kind: String,
    pub json: String,
}

/// Retained drain summary returned by every idempotent `close()` method.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiCloseReport {
    pub clean: bool,
    pub errors: Vec<String>,
}

#[derive(Serialize)]
struct ViewListEnvelope {
    builtin: Vec<AppBuiltinViewPreset>,
    persisted: Vec<ViewRecord>,
}

/// Top-level UI session coordinator borrowing an existing `TroveLibrary` connection.
#[derive(uniffi::Object)]
pub struct TroveUiApp {
    library: Arc<TroveLibrary>,
    core_library: Arc<Library>,
    ui_client: tokio::sync::Mutex<Option<Client>>,
    node_id: String,
    command_store: Arc<dyn CommandPersistenceStore>,
    closed: AtomicBool,
    children: Mutex<Vec<Weak<dyn ClosableSession>>>,
    close_state: tokio::sync::Mutex<Option<UiCloseReport>>,
}

#[uniffi::export]
impl TroveUiApp {
    /// Construct a `TroveUiApp` reusing an already-opened `TroveLibrary` connection.
    /// Never opens a second `TroveHost`, SQLite database, or transport pool.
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

        #[cfg(not(target_arch = "wasm32"))]
        let command_store: Arc<dyn CommandPersistenceStore> = match command_store_path {
            Some(path) => Arc::new(trove_ui::JsonFileCommandStore::new(path)),
            None => Arc::new(InMemoryCommandStore::default()),
        };
        #[cfg(target_arch = "wasm32")]
        let command_store: Arc<dyn CommandPersistenceStore> = {
            let _ = command_store_path;
            Arc::new(InMemoryCommandStore::default())
        };

        Ok(Arc::new(Self {
            library,
            core_library: Arc::new(core_lib),
            ui_client: tokio::sync::Mutex::new(independent_client),
            node_id: normalized_node,
            command_store,
            closed: AtomicBool::new(false),
            children: Mutex::new(Vec::new()),
            close_state: tokio::sync::Mutex::new(None),
        }))
    }

    /// Open a workspace session (tabs, 3-state sidebar pins, pane trees, layout solver,
    /// dual-playback audio ownership). Supplying `persisted_json` restores tabs/ratios/positions
    /// with all media panes forced paused for safe restart recovery.
    pub fn open_workspace(
        &self,
        persisted_json: Option<String>,
    ) -> Result<Arc<TroveUiWorkspace>, UiFfiError> {
        self.ensure_open()?;
        let initial = match persisted_json {
            Some(json) => {
                let snap: WorkspaceSnapshot =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                WorkspaceSession::from_persisted_snapshot(snap)
            }
            None => WorkspaceSession::new(self.library.workspace_id()),
        };
        let session = FactSession::start(
            initial,
            |_: &WorkspaceSnapshot| 0,
            WorkFactMode::EmitOrderedWork,
            |_id, work, _cancel| async move {
                let reply = match work {
                    WorkspaceWork::PersistWorkspace { .. } => WorkspaceReply::Persisted,
                    WorkspaceWork::DrainTabResources { tab_id, .. } => {
                        WorkspaceReply::TabDrained { tab_id }
                    }
                    WorkspaceWork::DrainAllSessions { .. } => WorkspaceReply::AllSessionsDrained,
                    _ => WorkspaceReply::Persisted,
                };
                Some(reply)
            },
        )?;
        let handle = Arc::new(TroveUiWorkspace { session });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Open a live `ViewSession` bound to `trove_core::library::Library` + `Library::watch()`.
    /// When `spec_json` is `None`, resolves persisted `trove:view` from `ViewStore` first,
    /// falling back to `app_builtin_views()` (with persisted directory mount refs attached).
    pub async fn open_view(
        &self,
        session_id: String,
        view_id: String,
        spec_json: Option<String>,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        self.ensure_open()?;
        if session_id.trim().is_empty() || view_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "session_id and view_id must be non-empty",
            ));
        }
        let spec = match spec_json {
            Some(json) => {
                let spec: ViewSpec =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                spec.validate().map_err(UiFfiError::from)?;
                spec
            }
            None => self.resolve_view_spec(&view_id).await?,
        };

        let driver_lib = self.core_library.clone();
        let initial = ViewSession::new(session_id, view_id, spec);
        let session = Arc::new(FactSession::start(
            initial,
            |v: &ViewSnapshot| v.generation,
            WorkFactMode::FactsOnly,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                async move { Some(execute_view_work(&lib, work).await) }
            },
        )?);

        // Forward live Library changes into the ViewSession so refresh banners and staleness stay exact.
        let watch_cancel = CancellationToken::new();
        let watch_stop = watch_cancel.clone();
        let watch_session = session.clone();
        let mut watch_stream = self.core_library.watch();
        let watch_task = rust_runtime::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = watch_stop.cancelled() => break,
                    item = watch_stream.next() => match item {
                        Some(Ok(space_state)) => {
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
            watch_cancel,
            watch_task: Mutex::new(Some(watch_task)),
        });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Open a live `InspectorSession` backed by `trove_core::library::Library`.
    pub fn open_inspector(&self) -> Result<Arc<TroveUiInspector>, UiFfiError> {
        self.ensure_open()?;
        let driver_lib = self.core_library.clone();
        let session = FactSession::start(
            InspectorSession::new(),
            |v: &InspectorSnapshot| v.generation,
            WorkFactMode::FactsOnly,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                async move { Some(execute_inspector_work(&lib, work).await) }
            },
        )?;
        let handle = Arc::new(TroveUiInspector { session });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Open a live `ActionCenter` backed by `trove_core::library::Library` and the configured
    /// `CommandPersistenceStore` (restoring any unresolved commands from prior runs).
    pub fn open_action_center(&self) -> Result<Arc<TroveUiActionCenter>, UiFfiError> {
        self.ensure_open()?;
        let persisted = self.command_store.load_unresolved()?;
        let initial = ActionCenter::from_persisted(persisted);
        let driver_lib = self.core_library.clone();
        let driver_store = self.command_store.clone();
        let session = FactSession::start(
            initial,
            |_: &ActionCenterSnapshot| 0,
            WorkFactMode::FactsOnly,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let st = driver_store.clone();
                async move { Some(execute_action_work_with_store(&lib, &*st, work).await) }
            },
        )?;
        let handle = Arc::new(TroveUiActionCenter { session });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Open a live `ViewEditorSession` for an existing persisted `trove:view` ID, a builtin
    /// preset slug, or a fresh Works view draft (`existing_view_id = None`).
    pub async fn open_view_editor(
        &self,
        existing_view_id: Option<String>,
        can_publish_mounts: bool,
    ) -> Result<Arc<TroveUiViewEditor>, UiFfiError> {
        self.ensure_open()?;
        let permissions = EditorPermissions {
            can_publish_mounts,
            ..EditorPermissions::default()
        };
        let initial = match existing_view_id {
            Some(view_id) => {
                if view_id.trim().is_empty() {
                    return Err(UiFfiError::invalid_input(
                        "existing_view_id must be non-empty when provided",
                    ));
                }
                match read_consistent_view_record(&self.core_library, &view_id).await {
                    Ok((record, version)) => {
                        ViewEditorSession::from_record(&record, Some(version), permissions)
                    }
                    Err(err)
                        if matches!(
                            err.code,
                            UiErrorCode::NotFound | UiErrorCode::InvalidArgument
                        ) =>
                    {
                        let preset_spec = self.resolve_builtin_view_spec(&view_id).await?;
                        ViewEditorSession::for_new_spec(preset_spec, permissions)
                    }
                    Err(err) => return Err(UiFfiError::from(err)),
                }
            }
            None => {
                let mut template = self.resolve_builtin_view_spec("recent_imports").await?;
                template.name = "Untitled View".into();
                template.mount = None;
                ViewEditorSession::for_new_spec(template, permissions)
            }
        };

        let driver_lib = self.core_library.clone();
        let session = FactSession::start(
            initial,
            |_: &ViewEditorSnapshot| 0,
            WorkFactMode::FactsOnly,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                async move { Some(execute_view_editor_work(&lib, work).await) }
            },
        )?;
        let handle = Arc::new(TroveUiViewEditor { session });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Open a per-pane `MediaStageSession` managing sequence navigation, `media_generation`
    /// gating, playback intent, in-place read error retry, and multi-phase close drain.
    pub fn open_media_stage(&self, pane_id: String) -> Result<Arc<TroveUiMediaStage>, UiFfiError> {
        self.ensure_open()?;
        if pane_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("pane_id must be non-empty"));
        }
        let session = FactSession::start(
            MediaStageSession::new(pane_id),
            |v: &MediaStageSnapshot| v.media_generation,
            WorkFactMode::EmitOrderedWork,
            |_id, work, _cancel| async move {
                let reply = match work {
                    MediaStageWork::StopAudio { .. } => MediaStageReply::AudioStopped { error: None },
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
                    MediaStageWork::DrainReads { .. } => {
                        MediaStageReply::ReadsDrained { error: None }
                    }
                    MediaStageWork::ReleaseSurfaces { .. } => {
                        MediaStageReply::SurfacesReleased { error: None }
                    }
                    MediaStageWork::AwaitBackendClose { .. } => {
                        MediaStageReply::BackendClosed { error: None }
                    }
                    MediaStageWork::CloseRustReader { .. } => {
                        MediaStageReply::RustReaderClosed { error: None }
                    }
                    // Fire-and-forget playback/audio notifications: benign no-op reply keeps
                    // `Store.tasks.active` bounded while remaining ignored during close drain.
                    MediaStageWork::SetPlayback { .. } | MediaStageWork::ApplyAudio { .. } => {
                        MediaStageReply::ReadsDrained { error: None }
                    }
                };
                Some(reply)
            },
        )?;
        let handle = Arc::new(TroveUiMediaStage { session });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Open a viewport-driven `ThumbnailWindowSession` enforcing decode budgets and
    /// protecting foreground active players under memory pressure.
    ///
    /// Note: in emitted JSON snapshots, `ready_leases` is encoded as a deterministic array of
    /// `OutputLease` objects (each embedding its `key: ThumbnailKey`) because JSON object keys
    /// must be strings.
    pub fn open_thumbnails(&self) -> Result<Arc<TroveUiThumbnails>, UiFfiError> {
        self.ensure_open()?;
        let session = FactSession::start_with_serializer(
            ThumbnailWindowSession::new("default", ResourceBudget::default()),
            |v: &ThumbnailWindowSnapshot| v.generation,
            serialize_thumbnail_window_snapshot,
            WorkFactMode::EmitWorkWithTaskId,
            |_id, work, cancel| async move {
                match work {
                    ThumbnailWork::DecodeThumbnail { .. } => {
                        // Host decodes asynchronously and completes via `complete_work_json`,
                        // or cancels via `SetViewport` / `ApplyBudgetPressure` / `Close`.
                        cancel.cancelled().await;
                        None
                    }
                    ThumbnailWork::ReleaseLease { lease_id, .. } => {
                        Some(ThumbnailReply::LeaseReleased { lease_id })
                    }
                    ThumbnailWork::EvictCacheEntry { key } => {
                        Some(ThumbnailReply::CacheEvicted { key })
                    }
                }
            },
        )?;
        let handle = Arc::new(TroveUiThumbnails { session });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Open a `ConnectionSession` wired to live route/readiness verification against the
    /// underlying `Library` connection.
    pub fn open_connection(&self) -> Result<Arc<TroveUiConnection>, UiFfiError> {
        self.ensure_open()?;
        let driver_lib = self.core_library.clone();
        let has_local_mgmt = self.library.has_management_sock();
        let is_remote_media = self.library.is_remote_media();
        let initial = ConnectionSession::new(self.node_id.clone(), self.library.workspace_id());
        let session = FactSession::start(
            initial,
            |v: &ConnectionSnapshot| v.route_generation,
            WorkFactMode::EmitOrderedWork,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                async move {
                    let reply = match work {
                        ConnectionWork::VerifyRoute {
                            node_id,
                            workspace_id,
                            route_generation,
                        } => match lib.state().await {
                            Ok(_) => {
                                let search_ready = lib
                                    .catalog()
                                    .search_readiness()
                                    .await
                                    .is_ok_and(|r| r.is_fully_ready());
                                ConnectionReply::RouteVerified {
                                    node_id,
                                    workspace_id,
                                    route_generation,
                                    capabilities: Capabilities {
                                        local_library: true,
                                        local_management: has_local_mgmt,
                                        remote_media: is_remote_media,
                                        remote_management: false,
                                        search_ready,
                                    },
                                }
                            }
                            Err(err) => {
                                let phase = match err.code {
                                    ErrorCode::PermissionDenied | ErrorCode::Unauthenticated => {
                                        ConnectionPhase::Unauthorized
                                    }
                                    _ => ConnectionPhase::DaemonUnavailable,
                                };
                                ConnectionReply::RouteFailed {
                                    route_generation,
                                    phase,
                                    error: UiError::from(err),
                                }
                            }
                        },
                        ConnectionWork::RunScopedRead {
                            read_key,
                            route_generation,
                        } => {
                            let _ = lib.state().await;
                            ConnectionReply::ScopedReadCompleted {
                                read_key,
                                route_generation,
                            }
                        }
                        ConnectionWork::ReconcileCommand { command_id, .. } => {
                            ConnectionReply::CommandReconciled {
                                command_id,
                                settled: false,
                            }
                        }
                    };
                    Some(reply)
                }
            },
        )?;
        let handle = Arc::new(TroveUiConnection { session });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Return combined builtin + persisted `trove:view` specs JSON (`{"builtin": [...], "persisted": [...]}`)
    /// for sidebar navigation and the view editor.
    pub async fn list_views_json(&self) -> Result<String, UiFfiError> {
        self.ensure_open()?;
        let persisted = self.load_persisted_views().await?;
        let refs = extract_builtin_mount_refs(&persisted);
        let seed = persisted
            .iter()
            .find_map(|rec| {
                rec.spec.query.orders.iter().find_map(|o| match &o.kind {
                    trove_core::library::views::OrderKind::Random { seed } => Some(seed.clone()),
                    _ => None,
                })
            })
            .unwrap_or_else(trove_core::library::views::engine::generate_random_seed);
        let builtin = app_builtin_views_with_refs(&refs, seed);
        serde_json::to_string(&ViewListEnvelope { builtin, persisted })
            .map_err(UiFfiError::serialization)
    }

    /// Query `CatalogSearch/Readiness` over the active library connection and return JSON.
    pub async fn search_readiness_json(&self) -> Result<String, UiFfiError> {
        self.ensure_open()?;
        let readiness = self
            .core_library
            .catalog()
            .search_readiness()
            .await
            .map_err(UiFfiError::from)?;
        serde_json::to_string(&readiness).map_err(UiFfiError::serialization)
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

    /// Gracefully and idempotently drain all active child UI sessions (including watch tasks
    /// and durable command persistence flushes) before closing the UI client domain.
    pub async fn close(&self) -> UiCloseReport {
        let mut guard = self.close_state.lock().await;
        if let Some(report) = guard.as_ref() {
            return report.clone();
        }
        self.closed.store(true, Ordering::Release);

        let live_children: Vec<Arc<dyn ClosableSession>> = {
            let mut list = self
                .children
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            std::mem::take(&mut *list)
                .into_iter()
                .filter_map(|weak| weak.upgrade())
                .collect()
        };

        let child_reports = join_all(live_children.iter().map(|c| c.close_erased())).await;
        let mut errors = Vec::new();
        for report in child_reports {
            if !report.clean {
                errors.extend(report.errors);
            }
        }

        if let Some(client) = self.ui_client.lock().await.take() {
            client.close().await;
        }

        let report = UiCloseReport {
            clean: errors.is_empty(),
            errors,
        };
        *guard = Some(report.clone());
        report
    }
}

#[cfg(unix)]
#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveUiApp {
    /// Attach a live `TroveUiManagement` session connected over a local daemon `management.sock`.
    pub fn attach_management_unix(
        &self,
        management_sock: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiManagement>, UiFfiError> {
        self.ensure_open()?;
        if !crate::library::valid_scope_pub(&workspace_id) {
            return Err(UiFfiError::invalid_input("invalid workspace_id"));
        }
        let (client_handle, backend) =
            crate::library::daemon::unix_management_client(&management_sock)?;
        let inner = management::ManagementInner::start(
            self.node_id.clone(),
            workspace_id,
            Arc::new(backend),
            Some(client_handle),
            Some(self.core_library.clone()),
        )?;
        let handle = Arc::new(TroveUiManagement { inner });
        self.register_child(&handle);
        Ok(handle)
    }

    /// Attach a live `TroveUiManagement` session over an active direct paired HTTPS Library
    /// connection using an explicit separate NAS management authorization token.
    pub fn attach_management_paired(
        &self,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiManagement>, UiFfiError> {
        self.ensure_open()?;
        if !crate::library::valid_scope_pub(&workspace_id) || management_token.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "invalid workspace_id or management_token",
            ));
        }
        let backend = trove_host::browser_capture::paired_management_client(
            self.library.client(),
            &management_token,
        )
        .map_err(|_| {
            UiFfiError::invalid_input(
                "paired management requires a direct authenticated HTTPS connection and distinct management token",
            )
        })?;
        let inner = management::ManagementInner::start(
            self.node_id.clone(),
            workspace_id,
            Arc::new(backend),
            None,
            Some(self.core_library.clone()),
        )?;
        let handle = Arc::new(TroveUiManagement { inner });
        self.register_child(&handle);
        Ok(handle)
    }
}

impl TroveUiApp {
    fn ensure_open(&self) -> Result<(), UiFfiError> {
        if self.closed.load(Ordering::Acquire) || self.library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        Ok(())
    }

    fn register_child<T: ClosableSession + 'static>(&self, child: &Arc<T>) {
        let mut children = self
            .children
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        children.retain(|weak| weak.strong_count() > 0);
        let erased: Arc<dyn ClosableSession> = child.clone();
        children.push(Arc::downgrade(&erased));
    }

    async fn load_persisted_views(&self) -> Result<Vec<ViewRecord>, UiFfiError> {
        let mut out = Vec::new();
        let mut after = String::new();
        while out.len() < MAX_LISTED_VIEWS {
            let remaining = (MAX_LISTED_VIEWS - out.len()).min(128) as u32;
            match self.core_library.view_store().list(after, remaining).await {
                Ok(page) => {
                    out.extend(page.entries);
                    if !page.has_more || page.through.is_empty() {
                        break;
                    }
                    after = page.through;
                }
                Err(err)
                    if matches!(err.code, ErrorCode::NotFound | ErrorCode::FailedPrecondition) =>
                {
                    break;
                }
                Err(err) => return Err(UiFfiError::from(err)),
            }
        }
        Ok(out)
    }

    async fn resolve_view_spec(&self, view_id: &str) -> Result<ViewSpec, UiFfiError> {
        match self.core_library.view_store().get(view_id.to_owned()).await {
            Ok(record) => return Ok(record.spec),
            Err(err)
                if matches!(
                    err.code,
                    ErrorCode::NotFound
                        | ErrorCode::InvalidArgument
                        | ErrorCode::FailedPrecondition
                ) => {}
            Err(err) => return Err(UiFfiError::from(err)),
        }
        self.resolve_builtin_view_spec(view_id).await
    }

    async fn resolve_builtin_view_spec(&self, view_id: &str) -> Result<ViewSpec, UiFfiError> {
        let persisted = self.load_persisted_views().await.unwrap_or_default();
        let refs = extract_builtin_mount_refs(&persisted);
        let seed = trove_core::library::views::engine::generate_random_seed();
        app_builtin_views_with_refs(&refs, seed)
            .into_iter()
            .find(|preset| {
                preset.id == view_id
                    || (view_id == "imported-file" && preset.id == "imported_file")
            })
            .map(|preset| preset.spec)
            .ok_or_else(|| UiFfiError::NotFound {
                message: format!("unknown view id: {view_id}"),
            })
    }
}

fn extract_builtin_mount_refs(persisted: &[ViewRecord]) -> AppBuiltinMountRefs {
    let mut refs = AppBuiltinMountRefs::default();
    for rec in persisted {
        let Some(mount) = &rec.spec.mount else {
            continue;
        };
        let identity_id = mount.definition.identity.id.as_str();
        let subroot_head = mount.subroot.first().map(String::as_str);
        if refs.native_view_id.is_none()
            && (identity_id == trove_core::library::views::presets::NATIVE_VIEW
                || rec.spec.name.eq_ignore_ascii_case("native"))
        {
            refs.native_view_id = Some(rec.item_id.clone());
        } else if refs.imported_file_view_id.is_none()
            && (subroot_head == Some("imported-files")
                || rec.spec.name.eq_ignore_ascii_case("imported-file")
                || rec.spec.name.eq_ignore_ascii_case("imported_file"))
        {
            refs.imported_file_view_id = Some(rec.item_id.clone());
        } else if refs.stash_view_id.is_none()
            && (subroot_head == Some("Stash %2F") || rec.spec.name.eq_ignore_ascii_case("stash"))
        {
            refs.stash_view_id = Some(rec.item_id.clone());
        }
    }
    refs
}

// ============================================================================
// TroveUiWorkspace
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiWorkspace {
    session: FactSession<WorkspaceSession>,
}

#[uniffi::export]
impl TroveUiWorkspace {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: WorkspaceIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    /// Compute exact pane frames, divider rects, and non-destructive narrow degradation JSON
    /// for the active tab. When `chrome_json` is `None`, treats `(width, height)` as net content
    /// area (`LayoutChrome::net()`), yielding exact 350/650 at 1000 pt and 300/540 at 840 pt.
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
            Some(json) => serde_json::from_str::<LayoutChrome>(&json)
                .map_err(UiFfiError::invalid_json)?,
            None => LayoutChrome::net(),
        };
        let view = self.session.current_view()?;
        let active_tab = view
            .tabs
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

    /// Serialize the current `WorkspaceSnapshot` for local device persistence.
    pub fn persist_json(&self) -> Result<String, UiFfiError> {
        let view = self.session.current_view()?;
        serde_json::to_string(&view).map_err(UiFfiError::serialization)
    }

    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let _ = self.session.dispatch(WorkspaceIntent::CloseWorkspace).await;
                self.session.shutdown().await
            })
            .await
    }
}

impl ClosableSession for TroveUiWorkspace {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiWorkspace {
    fn drop(&mut self) {
        self.session.cancel();
    }
}

// ============================================================================
// TroveUiView
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiView {
    session: Arc<FactSession<ViewSession>>,
    watch_cancel: CancellationToken,
    watch_task: Mutex<Option<TaskHandle<()>>>,
}

#[uniffi::export]
impl TroveUiView {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ViewIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                self.watch_cancel.cancel();
                let task = self
                    .watch_task
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .take();
                if let Some(handle) = task {
                    handle.cancel();
                    let _ = handle.wait().await;
                }
                let _ = self.session.dispatch(ViewIntent::Close).await;
                self.session.shutdown().await
            })
            .await
    }
}

impl ClosableSession for TroveUiView {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiView {
    fn drop(&mut self) {
        self.watch_cancel.cancel();
        if let Some(handle) = self
            .watch_task
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        {
            handle.cancel();
        }
        self.session.cancel();
    }
}

// ============================================================================
// TroveUiInspector
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiInspector {
    session: FactSession<InspectorSession>,
}

#[uniffi::export]
impl TroveUiInspector {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: InspectorIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let _ = self.session.dispatch(InspectorIntent::Close).await;
                self.session.shutdown().await
            })
            .await
    }
}

impl ClosableSession for TroveUiInspector {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiInspector {
    fn drop(&mut self) {
        self.session.cancel();
    }
}

// ============================================================================
// TroveUiActionCenter
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiActionCenter {
    session: FactSession<ActionCenter>,
}

#[uniffi::export]
impl TroveUiActionCenter {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ActionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    /// Gracefully flush any unresolved commands to the durable command store before shutdown.
    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let rx = self.session.subscribe_views();
                let already_closed = self.session.current_view().is_ok_and(|v| v.closed);
                if !already_closed {
                    let _ = self.session.dispatch(ActionIntent::Close).await;
                    self.session.wait_view_until(rx, |v| v.closed).await;
                }
                self.session.shutdown().await
            })
            .await
    }
}

impl ClosableSession for TroveUiActionCenter {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiActionCenter {
    fn drop(&mut self) {
        self.session.cancel();
    }
}

// ============================================================================
// TroveUiViewEditor
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiViewEditor {
    session: FactSession<ViewEditorSession>,
}

#[uniffi::export]
impl TroveUiViewEditor {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ViewEditorIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let _ = self.session.dispatch(ViewEditorIntent::Cancel).await;
                self.session.shutdown().await
            })
            .await
    }
}

impl ClosableSession for TroveUiViewEditor {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiViewEditor {
    fn drop(&mut self) {
        self.session.cancel();
    }
}

// ============================================================================
// TroveUiMediaStage
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiMediaStage {
    session: FactSession<MediaStageSession>,
}

#[uniffi::export]
impl TroveUiMediaStage {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: MediaStageIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    /// Drive the strict multi-phase close drain (`DrainingReads -> StoppingAudio ->
    /// ReleasingSurfaces -> AwaitingBackendAck -> AwaitingRustClose -> Closed`) idempotently.
    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let rx = self.session.subscribe_views();
                let already_closed = self
                    .session
                    .current_view()
                    .is_ok_and(|v| matches!(v.close_phase, MediaStageClosePhase::Closed { .. }));
                if !already_closed {
                    let _ = self.session.dispatch(MediaStageIntent::Close).await;
                    self.session
                        .wait_view_until(rx, |v| {
                            matches!(v.close_phase, MediaStageClosePhase::Closed { .. })
                        })
                        .await;
                }
                let mut errors = Vec::new();
                if let Ok(view) = self.session.current_view()
                    && let MediaStageClosePhase::Closed { report } = view.close_phase
                {
                    for err in report
                        .read_errors
                        .into_iter()
                        .chain(report.backend_errors)
                        .chain(report.cleanup_errors)
                    {
                        errors.push(err.message);
                    }
                }
                let shutdown = self.session.shutdown().await;
                errors.extend(shutdown.errors);
                UiCloseReport {
                    clean: errors.is_empty(),
                    errors,
                }
            })
            .await
    }
}

impl ClosableSession for TroveUiMediaStage {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiMediaStage {
    fn drop(&mut self) {
        self.session.cancel();
    }
}

// ============================================================================
// TroveUiThumbnails
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiThumbnails {
    session: FactSession<ThumbnailWindowSession>,
}

#[uniffi::export]
impl TroveUiThumbnails {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ThumbnailIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    /// Deliver an asynchronous host decode completion (`ThumbnailReply::Decoded` or
    /// `ThumbnailReply::DecodeFailed`) for a `task_id` previously emitted on `facts()`.
    pub async fn complete_work_json(
        &self,
        task_id: u64,
        reply_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let reply: ThumbnailReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive(task_id, reply).await
    }

    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let _ = self.session.dispatch(ThumbnailIntent::Close).await;
                self.session.shutdown().await
            })
            .await
    }
}

impl ClosableSession for TroveUiThumbnails {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiThumbnails {
    fn drop(&mut self) {
        self.session.cancel();
    }
}

/// JSON-compatible view of `ThumbnailWindowSnapshot`.
///
/// `ThumbnailWindowSnapshot.ready_leases` is a `BTreeMap<ThumbnailKey, OutputLease>` in Rust;
/// since JSON requires string object keys and every `OutputLease` already embeds its `key`,
/// we serialize `ready_leases` as a deterministic array ordered by `ThumbnailKey`.
#[derive(Serialize)]
struct JsonThumbnailWindowSnapshot<'a> {
    viewport_id: &'a str,
    generation: u64,
    budget: &'a ResourceBudget,
    active_players: usize,
    visible_keys: &'a [ThumbnailKey],
    prefetch_keys: &'a [ThumbnailKey],
    ready_leases: Vec<&'a OutputLease>,
    in_flight_visible: usize,
    in_flight_prefetch: usize,
    decoded_pixel_bytes: u64,
    cache_bytes: u64,
    cancelled_obsolete_count: u64,
    late_discarded_count: u64,
    closed: bool,
}

fn serialize_thumbnail_window_snapshot(
    view: &ThumbnailWindowSnapshot,
) -> Result<String, serde_json::Error> {
    let json_view = JsonThumbnailWindowSnapshot {
        viewport_id: &view.viewport_id,
        generation: view.generation,
        budget: &view.budget,
        active_players: view.active_players,
        visible_keys: &view.visible_keys,
        prefetch_keys: &view.prefetch_keys,
        ready_leases: view.ready_leases.values().collect(),
        in_flight_visible: view.in_flight_visible,
        in_flight_prefetch: view.in_flight_prefetch,
        decoded_pixel_bytes: view.decoded_pixel_bytes,
        cache_bytes: view.cache_bytes,
        cancelled_obsolete_count: view.cancelled_obsolete_count,
        late_discarded_count: view.late_discarded_count,
        closed: view.closed,
    };
    serde_json::to_string(&json_view)
}

// ============================================================================
// TroveUiConnection
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiConnection {
    session: FactSession<ConnectionSession>,
}

#[uniffi::export]
impl TroveUiConnection {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ConnectionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let _ = self.session.dispatch(ConnectionIntent::Close).await;
                self.session.shutdown().await
            })
            .await
    }
}

impl ClosableSession for TroveUiConnection {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiConnection {
    fn drop(&mut self) {
        self.session.cancel();
    }
}

// ============================================================================
// TroveUiManagement (live driver on Unix; portable stub type for UniFFI metadata)
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiManagement {
    #[cfg(unix)]
    inner: Arc<management::ManagementInner>,
}

#[uniffi::export]
impl TroveUiManagement {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.snapshot()
        }
        #[cfg(not(unix))]
        {
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        #[cfg(unix)]
        {
            self.inner.states()
        }
        #[cfg(not(unix))]
        {
            Box::pin(futures::stream::once(async {
                Err(UiFfiError::Unsupported {
                    message: "management sessions are only supported on Unix hosts".into(),
                })
            }))
        }
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        #[cfg(unix)]
        {
            self.inner.facts()
        }
        #[cfg(not(unix))]
        {
            Box::pin(futures::stream::once(async {
                Err(UiFfiError::Unsupported {
                    message: "management sessions are only supported on Unix hosts".into(),
                })
            }))
        }
    }

    /// Dispatch a domain-tagged management intent JSON:
    /// `{"domain": "subscriptions" | "routes" | "activity", "intent": {...}}`.
    pub async fn dispatch_json(&self, intent_json: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.dispatch_json(intent_json).await
        }
        #[cfg(not(unix))]
        {
            let _ = intent_json;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Convenience helper accepting a direct `SubscriptionOpsIntent` JSON payload.
    pub async fn dispatch_subscription_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.dispatch_subscription_json(intent_json).await
        }
        #[cfg(not(unix))]
        {
            let _ = intent_json;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Convenience helper accepting a direct `RouteOpsIntent` JSON payload.
    pub async fn dispatch_route_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.dispatch_route_json(intent_json).await
        }
        #[cfg(not(unix))]
        {
            let _ = intent_json;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Convenience helper accepting a direct `ActivityIntent` JSON payload.
    pub async fn dispatch_activity_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.dispatch_activity_json(intent_json).await
        }
        #[cfg(not(unix))]
        {
            let _ = intent_json;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Gracefully stop observation streams and UI actors without cancelling any backend jobs.
    pub async fn close(&self) -> UiCloseReport {
        #[cfg(unix)]
        {
            self.inner.close().await
        }
        #[cfg(not(unix))]
        {
            UiCloseReport {
                clean: true,
                errors: Vec::new(),
            }
        }
    }
}

impl ClosableSession for TroveUiManagement {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

#[cfg(unix)]
impl Drop for TroveUiManagement {
    fn drop(&mut self) {
        self.inner.cancel();
    }
}
