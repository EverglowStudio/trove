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
use rust_state::TaskId;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, broadcast, watch};
use trove_core::library::{
    ItemReadVersion, Library,
    views::{
        AppViewQuery, OrderKind, ViewAnchor, ViewLayout, ViewRecord, ViewSource, ViewSpec,
        presets::{AppBuiltinMountRefs, AppBuiltinViewPreset, app_builtin_views_with_refs},
    },
};
use trove_ui::{
    ActionCenter, ActionCenterSnapshot, ActionIntent, BoundaryNotice, Capabilities,
    CommandPersistenceStore, ConnectionIntent, ConnectionPhase, ConnectionReply, ConnectionSession,
    ConnectionSnapshot, ConnectionWork, EditorPermissions, InMemoryCommandStore, InspectorIntent,
    InspectorSession, InspectorSnapshot, LayoutChrome, ListColumnPreferences, MediaItemKind,
    MediaOpenTarget, MediaStageClosePhase, MediaStageError, MediaStageErrorKind, MediaStageIntent,
    MediaStageReply, MediaStageSession, MediaStageSnapshot, MediaStageWork, OutputLease,
    PageRequestDirection, PlaybackIntent, PlaybackState, Rect, ResourceBudget, ThumbnailIntent,
    ThumbnailKey, ThumbnailReply, ThumbnailWindowSession, ThumbnailWindowSnapshot, ThumbnailWork,
    UiError, UiErrorCode, ViewEditorIntent, ViewEditorSession, ViewEditorSnapshot, ViewIntent,
    ViewSession, ViewSnapshot, WorkspaceIntent, WorkspaceReply, WorkspaceSession,
    WorkspaceSnapshot, WorkspaceWork, build_batch_works_view_spec, compute_layout_with_stacks,
    driver::{
        execute_action_work_with_store, execute_inspector_work, execute_view_editor_work,
        execute_view_work, read_consistent_view_record,
    },
};
use weft_core::{ConnectError, ErrorCode, client::Client};

use crate::{
    MediaCommand, MediaError,
    library::{LibraryError, LibraryMediaOpenTarget, TroveLibrary, TroveLibraryMedia},
};
use session::{ClosableSession, FactSession, PendingWorkDirective, WorkFactMode};

type ActiveStageMedia = Arc<Mutex<Option<(u64, Arc<TroveLibraryMedia>)>>>;

/// Maximum persisted `trove:view` records loaded when enumerating sidebar/editor views.
const MAX_LISTED_VIEWS: usize = 512;
/// Bounded wait for platform-owned media-stage close acknowledgements before surfacing timeout.
const MEDIA_STAGE_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// Bounded wait for in-flight Rust media reads to drain before proceeding with media close.
const MEDIA_READ_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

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

#[derive(Clone, Debug, PartialEq, Eq)]
enum ChildTag {
    View { session_id: String },
    MediaStage { pane_id: String },
    Workspace,
    Inspector,
    ActionCenter,
    ViewEditor,
    Thumbnails,
    Connection,
    #[cfg(unix)]
    Management,
}

struct ChildEntry {
    tag: ChildTag,
    session: Weak<dyn ClosableSession>,
}

#[derive(Default)]
struct RegistryState {
    closing: bool,
    pending_factories: usize,
    children: Vec<ChildEntry>,
    closing_orphans: Vec<Arc<dyn ClosableSession>>,
    action_center: Option<Weak<TroveUiActionCenter>>,
}

struct ChildRegistry {
    state: Mutex<RegistryState>,
    factories_drained: Notify,
}

struct FactoryGuard {
    registry: Arc<ChildRegistry>,
}

impl Drop for FactoryGuard {
    fn drop(&mut self) {
        let mut state = self
            .registry
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.pending_factories = state.pending_factories.saturating_sub(1);
        if state.pending_factories == 0 {
            self.registry.factories_drained.notify_waiters();
        }
    }
}

impl ChildRegistry {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(RegistryState::default()),
            factories_drained: Notify::new(),
        })
    }

    fn enter_factory(self: &Arc<Self>, library: &TroveLibrary) -> Result<FactoryGuard, UiFfiError> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing || library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        state.pending_factories = state.pending_factories.saturating_add(1);
        Ok(FactoryGuard {
            registry: self.clone(),
        })
    }

    fn try_register_sync<T: ClosableSession + 'static>(
        &self,
        tag: ChildTag,
        child: &Arc<T>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = child.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.children.push(ChildEntry {
            tag,
            session: Arc::downgrade(&erased),
        });
        Ok(())
    }

    async fn register_or_drain_async<T: ClosableSession + 'static>(
        &self,
        tag: ChildTag,
        child: &Arc<T>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = child.clone();
        let rejected = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            if state.closing {
                true
            } else {
                state
                    .children
                    .retain(|entry| entry.session.strong_count() > 0);
                state.children.push(ChildEntry {
                    tag,
                    session: Arc::downgrade(&erased),
                });
                false
            }
        };
        if rejected {
            let _ = erased.close_erased().await;
            return Err(UiFfiError::Closed);
        }
        Ok(())
    }

    fn mark_closing(&self) {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.closing = true;
    }

    async fn wait_factories_drained(&self) {
        loop {
            let notified = self.factories_drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
                if state.pending_factories == 0 {
                    return;
                }
            }
            notified.await;
        }
    }

    fn take_all_for_close(&self) -> Vec<Arc<dyn ClosableSession>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        let mut out = Vec::new();
        for entry in std::mem::take(&mut state.children) {
            if let Some(session) = entry.session.upgrade() {
                push_unique_session(&mut out, session);
            }
        }
        if let Some(ac) = state.action_center.take().and_then(|weak| weak.upgrade()) {
            let erased: Arc<dyn ClosableSession> = ac;
            push_unique_session(&mut out, erased);
        }
        for orphan in std::mem::take(&mut state.closing_orphans) {
            push_unique_session(&mut out, orphan);
        }
        out
    }

    fn take_orphans(&self) -> Vec<Arc<dyn ClosableSession>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        std::mem::take(&mut state.closing_orphans)
    }

    fn live_matching(
        &self,
        view_session_ids: &[String],
        media_pane_ids: &[String],
    ) -> Vec<Arc<dyn ClosableSession>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        let mut out = Vec::new();
        for entry in &state.children {
            let matches = match &entry.tag {
                ChildTag::View { session_id } => view_session_ids.iter().any(|id| id == session_id),
                ChildTag::MediaStage { pane_id } => media_pane_ids.iter().any(|id| id == pane_id),
                _ => false,
            };
            if matches && let Some(session) = entry.session.upgrade() {
                push_unique_session(&mut out, session);
            }
        }
        out
    }

    fn live_non_workspace_sessions(&self) -> Vec<Arc<dyn ClosableSession>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        let mut out = Vec::new();
        for entry in &state.children {
            if matches!(entry.tag, ChildTag::Workspace) {
                continue;
            }
            if let Some(session) = entry.session.upgrade() {
                push_unique_session(&mut out, session);
            }
        }
        if let Some(ac) = state
            .action_center
            .as_ref()
            .and_then(|weak| weak.upgrade())
        {
            let erased: Arc<dyn ClosableSession> = ac;
            push_unique_session(&mut out, erased);
        }
        out
    }
}

fn push_unique_session(out: &mut Vec<Arc<dyn ClosableSession>>, candidate: Arc<dyn ClosableSession>) {
    let ptr = Arc::as_ptr(&candidate) as *const ();
    if !out
        .iter()
        .any(|existing| (Arc::as_ptr(existing) as *const ()) == ptr)
    {
        out.push(candidate);
    }
}

/// Top-level UI session coordinator borrowing an existing `TroveLibrary` connection.
#[derive(uniffi::Object)]
pub struct TroveUiApp {
    library: Arc<TroveLibrary>,
    core_library: Arc<Library>,
    ui_client: Arc<tokio::sync::Mutex<Option<Client>>>,
    node_id: String,
    command_store: Arc<dyn CommandPersistenceStore>,
    closed: AtomicBool,
    registry: Arc<ChildRegistry>,
    action_center_init: Mutex<()>,
    close_report: Mutex<Option<watch::Receiver<Option<UiCloseReport>>>>,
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
            ui_client: Arc::new(tokio::sync::Mutex::new(independent_client)),
            node_id: normalized_node,
            command_store,
            closed: AtomicBool::new(false),
            registry: ChildRegistry::new(),
            action_center_init: Mutex::new(()),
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

    /// Open a workspace session with an optional durable on-disk JSON persistence path
    /// (native targets). On commit/close, `PersistWorkspace` atomically writes to `store_path`
    /// and surfaces real I/O errors; `DrainTabResources` and `DrainAllSessions` close bound
    /// child sessions in `TroveUiApp`'s registry and await their real `UiCloseReport`s.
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
            None => load_workspace_or_new(self.library.workspace_id(), store_path.as_deref())?,
        };

        let registry = self.registry.clone();
        let last_persist_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let drain_errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let in_flight = Arc::new(InFlightTracker::default());
        let fact_sink: Arc<OnceLock<broadcast::Sender<UiFactEvent>>> = Arc::new(OnceLock::new());

        let drv_store_path = store_path;
        let drv_persist_err = last_persist_error.clone();
        let drv_drain_errs = drain_errors.clone();
        let drv_in_flight = in_flight.clone();
        let drv_facts = fact_sink.clone();

        let session = FactSession::start(
            initial,
            |_: &WorkspaceSnapshot| 0,
            WorkFactMode::EmitOrderedWork,
            move |_id, work, _cancel| {
                let registry = registry.clone();
                let store_path = drv_store_path.clone();
                let persist_err = drv_persist_err.clone();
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
                        WorkspaceWork::PersistWorkspace { snapshot } => {
                            if let Some(path) = store_path {
                                match persist_workspace_snapshot(&path, &snapshot).await {
                                    Ok(()) => {
                                        *persist_err
                                            .lock()
                                            .unwrap_or_else(|err| err.into_inner()) = None;
                                    }
                                    Err(message) => {
                                        *persist_err
                                            .lock()
                                            .unwrap_or_else(|err| err.into_inner()) =
                                            Some(message.clone());
                                        if let Some(tx) = facts.get() {
                                            let _ = tx.send(UiFactEvent {
                                                kind: "workspace_persist_failed".into(),
                                                json: serde_json::json!({
                                                    "kind": "workspace_persist_failed",
                                                    "error": message,
                                                })
                                                .to_string(),
                                            });
                                        }
                                    }
                                }
                            }
                            Some(WorkspaceReply::Persisted)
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
                            let mut errs =
                                drain_errs.lock().unwrap_or_else(|err| err.into_inner());
                            for report in reports {
                                if !report.clean {
                                    errs.extend(report.errors);
                                }
                            }
                            Some(WorkspaceReply::TabDrained { tab_id })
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
                            let mut errs =
                                drain_errs.lock().unwrap_or_else(|err| err.into_inner());
                            for report in reports {
                                if !report.clean {
                                    errs.extend(report.errors);
                                }
                            }
                            Some(WorkspaceReply::AllSessionsDrained)
                        }
                        WorkspaceWork::CloneViewSession { .. }
                        | WorkspaceWork::OpenMediaInPane { .. }
                        | WorkspaceWork::PauseMediaPane { .. }
                        | WorkspaceWork::ResumeMediaPane { .. }
                        | WorkspaceWork::MuteAudioPane { .. }
                        | WorkspaceWork::ApplyAudioState { .. }
                        | WorkspaceWork::StopAudioTrack { .. } => None,
                    }
                }
            },
        )?;
        let _ = fact_sink.set(session.fact_sender());
        let handle = Arc::new(TroveUiWorkspace {
            session,
            last_persist_error,
            drain_errors,
            in_flight,
        });
        self.registry
            .try_register_sync(ChildTag::Workspace, &handle)?;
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
        let _guard = self.registry.enter_factory(&self.library)?;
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
        self.open_view_with_spec(session_id, view_id, spec).await
    }

    /// Open a live `ViewSession` and atomically restore a serialized view pane context
    /// (`layout`, `path`/`column_path`, `query_override`/`query_override_json`, `selection`,
    /// `anchor`, and device-local `list_column_prefs`), immediately issuing the initial or
    /// anchor-relocate page query (Apple P1 #8).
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
        let spec = match spec_json {
            Some(json) => {
                let spec: ViewSpec =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                spec.validate().map_err(UiFfiError::from)?;
                spec
            }
            None => self.resolve_view_spec(&view_id).await?,
        };
        let restore_intent = match context_json {
            Some(ctx_json) if !ctx_json.trim().is_empty() => {
                Some(parse_view_open_context(&ctx_json, spec.presentation.layout)?)
            }
            _ => None,
        };
        let handle = self.open_view_with_spec(session_id, view_id, spec).await?;
        if let Some(intent) = restore_intent {
            let _ = handle.session.dispatch(intent).await?;
        }
        Ok(handle)
    }

    /// Open a live `TroveUiView` scoped strictly to an explicit list of authorized imported
    /// `work_ids` from a job batch (Wave 3B P1 #18), immediately requesting its initial page.
    pub async fn open_batch_view(
        &self,
        session_id: String,
        run_command_id: String,
        work_ids: Vec<String>,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if session_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("session_id must be non-empty"));
        }
        let spec =
            build_batch_works_view_spec(&run_command_id, &work_ids).map_err(UiFfiError::from)?;
        let view_id = format!("batch:{}", run_command_id.trim());
        let handle = self.open_view_with_spec(session_id, view_id, spec).await?;
        let _ = handle
            .session
            .dispatch(ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .await?;
        Ok(handle)
    }

    /// Open a live `InspectorSession` backed by `trove_core::library::Library`.
    pub fn open_inspector(&self) -> Result<Arc<TroveUiInspector>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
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
        self.registry
            .try_register_sync(ChildTag::Inspector, &handle)?;
        Ok(handle)
    }

    /// Return the single shared live `ActionCenter` for this `TroveUiApp`, backed by
    /// `trove_core::library::Library` and the configured `CommandPersistenceStore`
    /// (preventing multiple centers from clobbering each other's durable command store).
    pub fn open_action_center(&self) -> Result<Arc<TroveUiActionCenter>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let _init_lock = self
            .action_center_init
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        {
            let state = self
                .registry
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.closing || self.library.is_closed() {
                return Err(UiFfiError::Closed);
            }
            if let Some(existing) = state
                .action_center
                .as_ref()
                .and_then(|weak| weak.upgrade())
                && existing.session.snapshot().is_ok()
            {
                return Ok(existing);
            }
        }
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
        }
        Ok(handle)
    }

    /// Open a live `ViewEditorSession` for an existing persisted `trove:view` ID, a builtin
    /// preset slug, or a fresh Works view draft (`existing_view_id = None`).
    pub async fn open_view_editor(
        &self,
        existing_view_id: Option<String>,
        can_publish_mounts: bool,
    ) -> Result<Arc<TroveUiViewEditor>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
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
        self.registry
            .register_or_drain_async(ChildTag::ViewEditor, &handle)
            .await?;
        Ok(handle)
    }

    /// Open a per-pane `MediaStageSession` bound to this `TroveUiApp`'s real `TroveLibrary`.
    ///
    /// Executes `OpenMedia`, `SeekMedia`, `SetPlayback`, `DrainReads`, and `CloseRustReader`
    /// directly against real `TroveLibraryMedia` / `TroveMediaSession` handles, and retains
    /// platform-owned steps (`StopAudio`, `ReleaseSurfaces`, `AwaitBackendClose`) in
    /// `pending_work` until the host acknowledges them via `complete_work_json`.
    pub fn open_media_stage(&self, pane_id: String) -> Result<Arc<TroveUiMediaStage>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if pane_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("pane_id must be non-empty"));
        }
        let library = self.library.clone();
        let active_media: ActiveStageMedia = Arc::new(Mutex::new(None));
        let drv_media = active_media.clone();
        let ser_media = active_media.clone();

        let session = FactSession::start_with_pending_work(
            MediaStageSession::new(pane_id.clone()),
            |v: &MediaStageSnapshot| v.media_generation,
            move |view, pending_work| {
                let active_gen = ser_media
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .as_ref()
                    .map(|(held_gen, _)| *held_gen);
                serialize_media_stage_snapshot(view, pending_work, active_gen)
            },
            is_media_stage_host_work,
            WorkFactMode::EmitWorkWithTaskId,
            move |_id, work, cancel| {
                let library = library.clone();
                let active_media = drv_media.clone();
                async move {
                    match work {
                        MediaStageWork::OpenMedia {
                            media_generation,
                            target,
                            auto_play,
                            ..
                        } => {
                            let previous = {
                                let mut slot = active_media
                                    .lock()
                                    .unwrap_or_else(|err| err.into_inner());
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
                                return None;
                            }
                            let open_target = LibraryMediaOpenTarget {
                                item_id: target.file_id.clone(),
                                entry_id: target
                                    .binding_id
                                    .clone()
                                    .unwrap_or_else(|| target.row_id.clone()),
                                display_name: target.title.clone(),
                                expected_hash: target.expected_hash.clone(),
                                expected_size: target.expected_size,
                                media_type: default_mime_for_kind(target.media_kind).into(),
                            };
                            match library.open_media_target(open_target).await {
                                Ok(media) => {
                                    if cancel.is_cancelled() {
                                        let _ = media.close().await;
                                        return None;
                                    }
                                    if auto_play {
                                        let _ = media.media().command(MediaCommand::Play);
                                    }
                                    let replaced = {
                                        let mut slot = active_media
                                            .lock()
                                            .unwrap_or_else(|err| err.into_inner());
                                        match slot.as_ref() {
                                            Some((held_gen, _)) if *held_gen > media_generation => {
                                                Some(media)
                                            }
                                            _ => slot
                                                .replace((media_generation, media))
                                                .map(|(_, old)| old),
                                        }
                                    };
                                    if let Some(old) = replaced {
                                        let _ = old.close().await;
                                    }
                                    Some(MediaStageReply::MediaOpened {
                                        media_generation,
                                        duration_ms: None,
                                    })
                                }
                                Err(err) => Some(MediaStageReply::MediaOpenFailed {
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
                                let slot = active_media
                                    .lock()
                                    .unwrap_or_else(|err| err.into_inner());
                                slot.as_ref()
                                    .filter(|(held_gen, _)| *held_gen == media_generation)
                                    .map(|(_, m)| m.clone())
                            };
                            let Some(media) = held else {
                                return Some(MediaStageReply::SeekFailed {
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
                                Ok(_) => Some(MediaStageReply::SeekCompleted {
                                    media_generation,
                                    position_ms: target_ms,
                                }),
                                Err(err) => Some(MediaStageReply::SeekFailed {
                                    media_generation,
                                    error: map_media_error_to_stage_error(err),
                                }),
                            }
                        }
                        MediaStageWork::SetPlayback {
                            media_generation,
                            playing,
                            ..
                        } => {
                            let held = {
                                let slot = active_media
                                    .lock()
                                    .unwrap_or_else(|err| err.into_inner());
                                slot.as_ref()
                                    .filter(|(held_gen, _)| *held_gen == media_generation)
                                    .map(|(_, m)| m.clone())
                            };
                            if let Some(media) = held {
                                let cmd = if playing {
                                    MediaCommand::Play
                                } else {
                                    MediaCommand::Pause
                                };
                                let _ = media.media().command(cmd);
                            }
                            None
                        }
                        MediaStageWork::ApplyAudio { .. } => None,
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
                            Some(MediaStageReply::ReadsDrained { error })
                        }
                        MediaStageWork::CloseRustReader { .. } => {
                            let held = active_media
                                .lock()
                                .unwrap_or_else(|err| err.into_inner())
                                .take();
                            let error = match held {
                                Some((_, media)) => match media.close().await {
                                    Ok(()) => None,
                                    Err(err) => Some(UiError::new(
                                        UiErrorCode::Internal,
                                        err.to_string(),
                                    )),
                                },
                                None => None,
                            };
                            Some(MediaStageReply::RustReaderClosed { error })
                        }
                        // Platform-owned directives: NEVER fabricate instant success. The host
                        // observes these via `pending_work_json()` / snapshot / `facts()` and
                        // must settle them via `complete_work_json(task_id, reply_json)`.
                        MediaStageWork::RetireNativeMedia { .. }
                        | MediaStageWork::StopAudio { .. }
                        | MediaStageWork::ReleaseSurfaces { .. }
                        | MediaStageWork::AwaitBackendClose { .. } => {
                            cancel.cancelled().await;
                            None
                        }
                    }
                }
            },
        )?;
        let handle = Arc::new(TroveUiMediaStage {
            session,
            active_media,
        });
        self.registry
            .try_register_sync(ChildTag::MediaStage { pane_id }, &handle)?;
        Ok(handle)
    }

    /// Open a viewport-driven `ThumbnailWindowSession` enforcing decode budgets and
    /// protecting foreground active players under memory pressure.
    ///
    /// Note: in emitted JSON snapshots, `ready_leases` is encoded as a deterministic array of
    /// `OutputLease` objects (each embedding its `key: ThumbnailKey`) and `pending_work` lists
    /// all unacknowledged host-owned directives (`DecodeThumbnail`, `ReleaseLease`,
    /// `EvictCacheEntry`) so late subscribers or lagged fact consumers can recover 100% of
    /// outstanding work.
    pub fn open_thumbnails(&self) -> Result<Arc<TroveUiThumbnails>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let session = FactSession::start_with_pending_work(
            ThumbnailWindowSession::new("default", ResourceBudget::default()),
            |v: &ThumbnailWindowSnapshot| v.generation,
            serialize_thumbnail_window_snapshot,
            |_: &ThumbnailWork| true,
            WorkFactMode::EmitWorkWithTaskId,
            |_id, work, cancel| async move {
                match work {
                    ThumbnailWork::DecodeThumbnail { .. }
                    | ThumbnailWork::ReleaseLease { .. }
                    | ThumbnailWork::EvictCacheEntry { .. } => {
                        // All thumbnail decode/release/evict directives are host-owned and
                        // retained in `pending_work` until settled via `complete_work_json`
                        // or cancelled by `Effect::Cancel`.
                        cancel.cancelled().await;
                        None
                    }
                }
            },
        )?;
        let handle = Arc::new(TroveUiThumbnails { session });
        self.registry
            .try_register_sync(ChildTag::Thumbnails, &handle)?;
        Ok(handle)
    }

    /// Open a `ConnectionSession` wired to live route/readiness verification against the
    /// underlying `Library` connection.
    pub fn open_connection(&self) -> Result<Arc<TroveUiConnection>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let driver_lib = self.core_library.clone();
        let has_local_mgmt = self.library.has_management_sock();
        let is_remote_media = self.library.is_remote_media();
        let bound_node_id = self.node_id.clone();
        let bound_workspace_id = self.library.workspace_id().to_owned();
        let initial = ConnectionSession::new(self.node_id.clone(), self.library.workspace_id());
        let session = FactSession::start(
            initial,
            |v: &ConnectionSnapshot| v.route_generation,
            WorkFactMode::EmitOrderedWork,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let bound_node_id = bound_node_id.clone();
                let bound_workspace_id = bound_workspace_id.clone();
                async move {
                    let reply = match work {
                        ConnectionWork::VerifyRoute {
                            node_id,
                            workspace_id,
                            route_generation,
                        } => {
                            if node_id != bound_node_id || workspace_id != bound_workspace_id {
                                ConnectionReply::RouteFailed {
                                    route_generation,
                                    phase: ConnectionPhase::Unauthorized,
                                    error: UiError::new(
                                        UiErrorCode::PermissionDenied,
                                        format!(
                                            "connected library is bound to ({bound_node_id}, {bound_workspace_id}); cannot verify route for ({node_id}, {workspace_id})"
                                        ),
                                    ),
                                }
                            } else {
                                match lib.state().await {
                                    Ok(space_state) => {
                                        if space_state.key.workspace_id != workspace_id {
                                            ConnectionReply::RouteFailed {
                                                route_generation,
                                                phase: ConnectionPhase::Unauthorized,
                                                error: UiError::new(
                                                    UiErrorCode::FailedPrecondition,
                                                    format!(
                                                        "library space mismatch: connected '{}' != requested '{}'",
                                                        space_state.key.workspace_id, workspace_id
                                                    ),
                                                ),
                                            }
                                        } else {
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
                                    }
                                    Err(err) => {
                                        let phase = match err.code {
                                            ErrorCode::PermissionDenied
                                            | ErrorCode::Unauthenticated => {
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
                                }
                            }
                        }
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
        self.registry
            .try_register_sync(ChildTag::Connection, &handle)?;
        Ok(handle)
    }

    /// Return combined builtin + persisted `trove:view` specs JSON (`{"builtin": [...], "persisted": [...]}`)
    /// for sidebar navigation and the view editor.
    pub async fn list_views_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let persisted = self.load_persisted_views().await?;
        let refs = extract_builtin_mount_refs(&persisted);
        let seed = self.resolve_similar_seed(&persisted);
        let builtin = app_builtin_views_with_refs(&refs, seed);
        serde_json::to_string(&ViewListEnvelope { builtin, persisted })
            .map_err(UiFfiError::serialization)
    }

    /// Query `CatalogSearch/Readiness` over the active library connection and return JSON.
    pub async fn search_readiness_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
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
    ///
    /// Runs in an independently owned background task so dropping or cancelling any caller's
    /// `close()` future NEVER abandons the drain; all callers share the single retained
    /// `UiCloseReport`.
    pub async fn close(&self) -> UiCloseReport {
        let mut rx = {
            let mut slot = self
                .close_report
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(existing) = slot.as_ref() {
                existing.clone()
            } else {
                // Seal admission synchronously BEFORE spawning so concurrent factories observe
                // `closing == true` immediately.
                self.closed.store(true, Ordering::Release);
                self.registry.mark_closing();
                let (tx, rx) = watch::channel(None);
                *slot = Some(rx.clone());
                let registry = self.registry.clone();
                let ui_client = self.ui_client.clone();
                let handle = rust_runtime::spawn(async move {
                    // Wait for every in-flight factory to either register or drain its rejected child.
                    registry.wait_factories_drained().await;
                    let mut errors = Vec::new();
                    let live_children = registry.take_all_for_close();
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
                    if let Some(client) = ui_client.lock().await.take() {
                        client.close().await;
                    }
                    let report = UiCloseReport {
                        clean: errors.is_empty(),
                        errors,
                    };
                    let _ = tx.send(Some(report));
                });
                // Detach handle so dropping this caller's `close()` future never cancels the drain.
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

#[cfg(unix)]
#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveUiApp {
    /// Attach a live `TroveUiManagement` session connected over a local daemon `management.sock`.
    pub fn attach_management_unix(
        &self,
        management_sock: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiManagement>, UiFfiError> {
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
        self.registry
            .try_register_sync(ChildTag::Management, &handle)?;
        Ok(handle)
    }

    /// Attach a live `TroveUiManagement` session over an active direct paired HTTPS Library
    /// connection using an explicit separate NAS management authorization token.
    pub fn attach_management_paired(
        &self,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if !crate::library::valid_scope_pub(&workspace_id) || management_token.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "invalid workspace_id or management_token",
            ));
        }
        if workspace_id != self.library.workspace_id() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "management workspace_id '{workspace_id}' does not match connected library workspace '{}'",
                    self.library.workspace_id()
                ),
            });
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
        self.registry
            .try_register_sync(ChildTag::Management, &handle)?;
        Ok(handle)
    }
}

impl TroveUiApp {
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

    async fn open_view_with_spec(
        &self,
        session_id: String,
        view_id: String,
        spec: ViewSpec,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let driver_lib = self.core_library.clone();
        let initial = ViewSession::new(session_id.clone(), view_id, spec);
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
        self.registry
            .register_or_drain_async(ChildTag::View { session_id }, &handle)
            .await?;
        Ok(handle)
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
        if view_id == "similar"
            && let Some(rec) = find_persisted_similar_view(&persisted)
        {
            return Ok(rec.spec.clone());
        }
        let refs = extract_builtin_mount_refs(&persisted);
        let seed = self.resolve_similar_seed(&persisted);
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

    fn resolve_similar_seed(&self, persisted: &[ViewRecord]) -> String {
        if let Some(rec) = find_persisted_similar_view(persisted)
            && let Some(seed) = extract_random_seed(&rec.spec)
        {
            return seed;
        }
        deterministic_workspace_similar_seed(self.library.workspace_id())
    }
}

fn find_persisted_similar_view(persisted: &[ViewRecord]) -> Option<&ViewRecord> {
    persisted
        .iter()
        .find(|rec| rec.item_id == "similar")
        .or_else(|| {
            persisted
                .iter()
                .find(|rec| rec.spec.source == ViewSource::Similar)
        })
        .or_else(|| {
            persisted
                .iter()
                .find(|rec| rec.spec.name.eq_ignore_ascii_case("similar"))
        })
}

fn extract_random_seed(spec: &ViewSpec) -> Option<String> {
    spec.query.orders.iter().find_map(|o| match &o.kind {
        OrderKind::Random { seed } if !seed.is_empty() => Some(seed.clone()),
        _ => None,
    })
}

/// Deterministic, portable 16-lowercase-hex fallback seed derived from `workspace_id` so the
/// built-in `similar` view produces identical ordering across `list_views_json`, `open_view`,
/// `open_view_editor`, and restarts until the user explicitly re-randomizes it (G02).
fn deterministic_workspace_similar_seed(workspace_id: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in b"trove:builtin:similar:v1:"
        .iter()
        .chain(workspace_id.as_bytes())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // SplitMix64 finalizer for uniform hex distribution.
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^= hash >> 31;
    format!("{hash:016x}")
}

#[derive(Default)]
struct InFlightTracker {
    count: AtomicUsize,
    notify: Notify,
}

struct InFlightGuard {
    tracker: Arc<InFlightTracker>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.tracker.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.tracker.notify.notify_waiters();
        }
    }
}

impl InFlightTracker {
    fn enter(self: &Arc<Self>) -> InFlightGuard {
        self.count.fetch_add(1, Ordering::AcqRel);
        InFlightGuard {
            tracker: self.clone(),
        }
    }

    async fn wait_zero(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.count.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

fn load_workspace_or_new(
    workspace_id: &str,
    store_path: Option<&str>,
) -> Result<WorkspaceSession, UiFfiError> {
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(path) = store_path {
        let p = std::path::Path::new(path);
        match std::fs::read_to_string(p) {
            Ok(contents) => {
                let snap: WorkspaceSnapshot =
                    serde_json::from_str(&contents).map_err(UiFfiError::invalid_json)?;
                return Ok(WorkspaceSession::from_persisted_snapshot(snap));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(UiFfiError::Internal {
                    message: format!("failed to read workspace store '{path}': {err}"),
                });
            }
        }
    }
    #[cfg(target_arch = "wasm32")]
    let _ = store_path;
    Ok(WorkspaceSession::new(workspace_id))
}

async fn persist_workspace_snapshot(
    path: &str,
    snapshot: &WorkspaceSnapshot,
) -> Result<(), String> {
    let payload = serde_json::to_vec_pretty(snapshot)
        .map_err(|err| format!("failed to serialize workspace snapshot: {err}"))?;
    #[cfg(not(target_arch = "wasm32"))]
    {
        let target = std::path::PathBuf::from(path);
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            use std::io::Write;
            let parent = target
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| std::path::Path::new("."));
            std::fs::create_dir_all(parent).map_err(|err| {
                format!(
                    "failed to create workspace store directory '{}': {err}",
                    parent.display()
                )
            })?;
            static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
            let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let tmp_name = format!(
                ".{}.{}.{seq}.tmp",
                target
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("workspace"),
                std::process::id(),
            );
            let tmp_path = parent.join(tmp_name);
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_path)
                .map_err(|err| {
                    format!(
                        "failed to open temporary workspace file '{}': {err}",
                        tmp_path.display()
                    )
                })?;
            if let Err(err) = file.write_all(&payload).and_then(|()| file.sync_all()) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(format!(
                    "failed to write workspace store '{}': {err}",
                    target.display()
                ));
            }
            drop(file);
            if let Err(err) = std::fs::rename(&tmp_path, &target) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(format!(
                    "failed to commit workspace store '{}': {err}",
                    target.display()
                ));
            }
            Ok(())
        })
        .await
        .map_err(|err| format!("workspace persistence worker failed: {err}"))?
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = (path, payload);
        Ok(())
    }
}

fn default_mime_for_kind(kind: MediaItemKind) -> &'static str {
    match kind {
        MediaItemKind::Image => "image/png",
        MediaItemKind::Video => "video/mp4",
        MediaItemKind::Audio => "audio/mpeg",
        MediaItemKind::Comic | MediaItemKind::Other => "application/octet-stream",
    }
}

fn map_library_error_to_stage_error(err: LibraryError) -> MediaStageError {
    let (kind, can_retry) = match err {
        LibraryError::VersionChanged => (MediaStageErrorKind::VersionChanged, true),
        LibraryError::NotFound => (MediaStageErrorKind::NotFound, false),
        LibraryError::PermissionDenied => (MediaStageErrorKind::PermissionDenied, false),
        LibraryError::Unsupported | LibraryError::InvalidInput => {
            (MediaStageErrorKind::Unsupported, false)
        }
        _ => (MediaStageErrorKind::Unavailable, true),
    };
    MediaStageError {
        kind,
        message: err.to_string(),
        error_id: None,
        can_retry_in_place: can_retry,
    }
}

fn map_media_error_to_stage_error(err: MediaError) -> MediaStageError {
    let (kind, can_retry) = match err {
        MediaError::SourceChanged => (MediaStageErrorKind::VersionChanged, true),
        MediaError::Unsupported | MediaError::InvalidInput => {
            (MediaStageErrorKind::Unsupported, false)
        }
        _ => (MediaStageErrorKind::Unavailable, true),
    };
    MediaStageError {
        kind,
        message: err.to_string(),
        error_id: None,
        can_retry_in_place: can_retry,
    }
}

fn is_media_stage_host_work(work: &MediaStageWork) -> bool {
    matches!(
        work,
        MediaStageWork::RetireNativeMedia { .. }
            | MediaStageWork::StopAudio { .. }
            | MediaStageWork::ReleaseSurfaces { .. }
            | MediaStageWork::AwaitBackendClose { .. }
    )
}

#[derive(Deserialize)]
struct ViewOpenContextInput {
    #[serde(default)]
    layout: Option<ViewLayout>,
    #[serde(default)]
    path: Option<Vec<String>>,
    #[serde(default)]
    column_path: Option<Vec<String>>,
    #[serde(default)]
    query_override: Option<AppViewQuery>,
    #[serde(default)]
    query_override_json: Option<String>,
    #[serde(default)]
    selection: Option<String>,
    #[serde(default)]
    anchor: Option<serde_json::Value>,
    #[serde(default)]
    list_column_prefs: Option<ListColumnPreferences>,
}

fn parse_view_open_context(
    context_json: &str,
    default_layout: ViewLayout,
) -> Result<ViewIntent, UiFfiError> {
    let raw: ViewOpenContextInput =
        serde_json::from_str(context_json).map_err(UiFfiError::invalid_json)?;
    let query_override = match (raw.query_override, raw.query_override_json) {
        (Some(q), _) => Some(Box::new(q)),
        (None, Some(q_json)) if !q_json.trim().is_empty() => {
            let parsed: AppViewQuery =
                serde_json::from_str(&q_json).map_err(UiFfiError::invalid_json)?;
            Some(Box::new(parsed))
        }
        _ => None,
    };
    let anchor = match raw.anchor {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(row_id)) => Some(row_id),
        Some(other) => {
            let parsed: ViewAnchor =
                serde_json::from_value(other).map_err(UiFfiError::invalid_json)?;
            Some(parsed.row_id)
        }
    };
    let path = raw.path.or(raw.column_path).unwrap_or_default();
    Ok(ViewIntent::RestoreContext {
        layout: raw.layout.unwrap_or(default_layout),
        path,
        query_override,
        selection: raw.selection,
        anchor,
        list_column_prefs: raw.list_column_prefs,
    })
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
    last_persist_error: Arc<Mutex<Option<String>>>,
    drain_errors: Arc<Mutex<Vec<String>>>,
    in_flight: Arc<InFlightTracker>,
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

    /// Return the most recent workspace disk persistence error if persistence failed.
    pub fn last_persist_error(&self) -> Option<String> {
        self.last_persist_error
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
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
                self.in_flight.wait_zero().await;
                let mut errors = Vec::new();
                if let Some(err) = self
                    .last_persist_error
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .clone()
                {
                    errors.push(err);
                }
                {
                    let mut drained = self
                        .drain_errors
                        .lock()
                        .unwrap_or_else(|err| err.into_inner());
                    errors.extend(std::mem::take(&mut *drained));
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
                let mut errors = Vec::new();
                if let Ok(view) = self.session.current_view()
                    && let Some(persist_err) = view.last_persist_error
                {
                    errors.push(persist_err.message);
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
    active_media: ActiveStageMedia,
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

    /// Return the currently open Rust-backed `TroveLibraryMedia` handle so platform video/image
    /// pipelines can attach directly without bypassing Rust authorization or close drains.
    pub fn active_media(&self) -> Option<Arc<TroveLibraryMedia>> {
        self.active_media
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_ref()
            .map(|(_, media)| media.clone())
    }

    /// Return all unacknowledged host-owned work directives (`StopAudio`, `ReleaseSurfaces`,
    /// `AwaitBackendClose`) as a deterministic JSON array of `{"task_id": u64, "work": ...}`.
    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_work_json()
    }

    /// Deliver a platform host acknowledgement (`MediaStageReply::AudioStopped`,
    /// `SurfacesReleased`, `BackendClosed`, etc.) for a `task_id` emitted in `pending_work` / `facts()`.
    pub async fn complete_work_json(
        &self,
        task_id: u64,
        reply_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let reply: MediaStageReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive(task_id, reply).await
    }

    /// Drive the strict multi-phase close drain (`DrainingReads -> StoppingAudio ->
    /// ReleasingSurfaces -> AwaitingBackendAck -> AwaitingRustClose -> Closed`) idempotently.
    ///
    /// Platform-owned phases wait for real host acknowledgements via `complete_work_json`.
    /// If the host fails to acknowledge before `MEDIA_STAGE_CLOSE_TIMEOUT`, surfaces an
    /// explicit non-clean error while still closing any held Rust media reader to prevent leaks.
    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let mut errors = Vec::new();
                let rx = self.session.subscribe_views();
                let current_phase = self
                    .session
                    .current_view()
                    .ok()
                    .map(|v| v.close_phase);
                if matches!(current_phase, Some(MediaStageClosePhase::Idle)) {
                    let _ = self.session.dispatch(MediaStageIntent::Close).await;
                }
                if !matches!(current_phase, Some(MediaStageClosePhase::Closed { .. })) {
                    let wait = self.session.wait_view_until(rx, |v| {
                        matches!(v.close_phase, MediaStageClosePhase::Closed { .. })
                    });
                    if weft_core::timeout(MEDIA_STAGE_CLOSE_TIMEOUT, wait)
                        .await
                        .is_err()
                    {
                        let stuck = self
                            .session
                            .current_view()
                            .ok()
                            .map(|v| format!("{:?}", v.close_phase))
                            .unwrap_or_else(|| "unknown".into());
                        errors.push(format!(
                            "media stage close timed out awaiting host acknowledgements in phase {stuck}"
                        ));
                    }
                }
                let mut skipped_rust_reader_close = false;
                if let Ok(view) = self.session.current_view()
                    && let MediaStageClosePhase::Closed { report } = view.close_phase
                {
                    skipped_rust_reader_close = report.skipped_rust_reader_close;
                    for err in report
                        .read_errors
                        .into_iter()
                        .chain(report.backend_errors)
                        .chain(report.cleanup_errors)
                    {
                        errors.push(err.message);
                    }
                    if skipped_rust_reader_close && errors.is_empty() {
                        errors.push(
                            "backend close unacknowledged; skipped blocking reader close".into(),
                        );
                    }
                }
                // Close any remaining Rust media handle UNLESS backend release was unacknowledged
                // (calling blocking `media.close().await` without backend release ack would deadlock!).
                let leftover = self
                    .active_media
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .take();
                if let Some((_, media)) = leftover {
                    if skipped_rust_reader_close {
                        media.begin_close();
                    } else if let Err(err) = media.close().await {
                        errors.push(err.to_string());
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
        if let Some((_, media)) = self
            .active_media
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_ref()
        {
            media.begin_close();
        }
        self.session.cancel();
    }
}

/// JSON view of `MediaStageSnapshot` embedding unacknowledged host-owned work directives.
#[derive(Serialize)]
struct JsonMediaStageSnapshot<'a> {
    pane_id: &'a str,
    media_generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_target: Option<&'a MediaOpenTarget>,
    group_index: Option<usize>,
    member_index: Option<usize>,
    playback_state: &'a PlaybackState,
    playback_intent: PlaybackIntent,
    position_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
    volume: f32,
    user_muted: bool,
    last_rendered_frame_generation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    boundary_notice: Option<BoundaryNotice>,
    close_phase: &'a MediaStageClosePhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_media_generation: Option<u64>,
    pending_work: Vec<PendingWorkDirective<&'a MediaStageWork>>,
}

fn serialize_media_stage_snapshot(
    view: &MediaStageSnapshot,
    pending_work: &BTreeMap<TaskId, MediaStageWork>,
    active_media_generation: Option<u64>,
) -> Result<String, serde_json::Error> {
    let directives: Vec<PendingWorkDirective<&MediaStageWork>> = pending_work
        .iter()
        .map(|(task_id, work)| PendingWorkDirective {
            task_id: *task_id,
            work,
        })
        .collect();
    let json_view = JsonMediaStageSnapshot {
        pane_id: &view.pane_id,
        media_generation: view.media_generation,
        current_target: view.current_target.as_ref(),
        group_index: view.group_index,
        member_index: view.member_index,
        playback_state: &view.playback_state,
        playback_intent: view.playback_intent,
        position_ms: view.position_ms,
        duration_ms: view.duration_ms,
        volume: view.volume,
        user_muted: view.user_muted,
        last_rendered_frame_generation: view.last_rendered_frame_generation,
        boundary_notice: view.boundary_notice,
        close_phase: &view.close_phase,
        active_media_generation,
        pending_work: directives,
    };
    serde_json::to_string(&json_view)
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

    /// Return all unacknowledged host-owned thumbnail directives (`DecodeThumbnail`,
    /// `ReleaseLease`, `EvictCacheEntry`) as a deterministic JSON array of
    /// `{"task_id": u64, "work": ...}` so late subscribers or lagged fact consumers never lose work.
    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_work_json()
    }

    /// Deliver an asynchronous host completion (`ThumbnailReply::Decoded`, `DecodeFailed`,
    /// `LeaseReleased`, or `CacheEvicted`) for a `task_id` emitted in `pending_work` / `facts()`.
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
    pending_work: Vec<PendingWorkDirective<&'a ThumbnailWork>>,
}

fn serialize_thumbnail_window_snapshot(
    view: &ThumbnailWindowSnapshot,
    pending_work: &BTreeMap<TaskId, ThumbnailWork>,
) -> Result<String, serde_json::Error> {
    let directives: Vec<PendingWorkDirective<&ThumbnailWork>> = pending_work
        .iter()
        .map(|(task_id, work)| PendingWorkDirective {
            task_id: *task_id,
            work,
        })
        .collect();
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
        pending_work: directives,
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
