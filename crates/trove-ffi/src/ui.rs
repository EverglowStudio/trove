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
use rust_state::{Input, Store, TaskId};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, broadcast, watch};
use trove_core::library::{
    ItemQueryScope, ItemReadVersion, ItemVersion, Library,
    catalog::search::{ResolvedSearchHit, SearchField, SearchHit, SearchKind, SearchMatch},
    views::{
        AppViewQuery, ViewAnchor, ViewLayout, ViewRecord, ViewSource, ViewSpec,
        presets::{AppBuiltinMountRefs, AppBuiltinViewPreset, app_builtin_views_with_refs},
    },
};
use trove_ui::{
    ActionCenter, ActionCenterSnapshot, ActionIntent, ActionReply, ActionWork, ActivityIntent,
    ActivityReply, ActivitySession, ActivitySnapshot, ActivityWork, BatchViewOpenContext,
    BoundaryNotice, BuiltinViewAlias, Capabilities, CommandPersistenceStore, CommandReceipt,
    ConnectionIntent, ConnectionSession, ConnectionSnapshot, DirectoryMountContext,
    EditorPermissions, InMemoryCommandStore,
    InspectorIntent, InspectorSession, InspectorSnapshot, JobRowState, JobsBadge, LayoutChrome,
    ListColumnPreferences, MediaItemKind, MediaOpenTarget, MediaSequenceSource,
    MediaSequenceWindow, MediaStageClosePhase, MediaStageError, MediaStageErrorKind,
    MediaStageFact, MediaStageIntent, MediaStageReply, MediaStageSession, MediaStageSnapshot,
    MediaStageWork, OutputLease, PageRequestDirection, PlaybackIntent, PlaybackState,
    ReconcileOutcome, Rect, ResourceBudget, SyncCommitRecord, SyncCommitState, ThumbnailIntent,
    ThumbnailKey, ThumbnailReply, ThumbnailWindowSession, ThumbnailWindowSnapshot, ThumbnailWork,
    UiError, UiErrorCode, VIEW_PAGE_SIZE, ViewEditorIntent, ViewEditorReply, ViewEditorSession,
    ViewEditorSnapshot, ViewEditorWork, ViewIntent, ViewReference, ViewReply, ViewSession,
    ViewSnapshot, ViewThisBatchState, ViewWork, WorkspaceIntent, WorkspaceReply, WorkspaceSession,
    WorkspaceSnapshot, WorkspaceWork, build_batch_view_context, build_batch_works_view_spec,
    compute_layout_with_stacks,
    driver::{
        CANONICAL_BUILTIN_SIMILAR_SEED, CommitSettlementCheck, SyncWatermarkSnapshot,
        check_commit_settled, confirm_remote_watermark_snapshot,
        connection_intent_for_action_receipt, connection_intent_for_view_save,
        execute_action_work_with_store, execute_connection_work, execute_inspector_work,
        execute_view_editor_work, execute_view_work, fulfill_media_stage_boundary_request,
        list_persisted_views, query_library_sync_watermark, query_remote_watermark_confirmation,
        read_consistent_view_record, resolve_media_sequence_for_source, resolve_view_reference,
    },
};
use weft_core::{ConnectError, ErrorCode, client::Client};

use crate::{
    MediaCommand, MediaError,
    library::{LibraryError, LibraryMediaOpenTarget, TroveLibrary, TroveLibraryMedia},
};
use session::{ClosableSession, FactSession, PendingWorkDirective, WorkFactMode};

type ActiveStageMedia = Arc<Mutex<Option<(u64, Arc<TroveLibraryMedia>)>>>;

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

#[derive(Serialize)]
struct ResolvedViewReferenceWire {
    view_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    persisted_item_id: Option<String>,
    spec: ViewSpec,
}

#[derive(Serialize)]
struct ResolvedMediaSequenceWire {
    window: MediaSequenceWindow,
    group_index: usize,
    member_index: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncWatermarkWire {
    node_id: String,
    workspace_id: String,
    epoch: String,
    change_head: u64,
    #[serde(with = "trove_ui::item_version_serde")]
    applied_version: ItemVersion,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    watermark_token: Option<String>,
}

impl SyncWatermarkWire {
    fn from_snapshot(snap: &SyncWatermarkSnapshot) -> Self {
        Self {
            node_id: snap.node_id.clone(),
            workspace_id: snap.workspace_id.clone(),
            epoch: snap.epoch.clone(),
            change_head: snap.change_head,
            applied_version: snap.applied_version.clone(),
            watermark_token: Some(snap.watermark_token()),
        }
    }

    fn into_snapshot(self) -> SyncWatermarkSnapshot {
        SyncWatermarkSnapshot {
            node_id: self.node_id,
            workspace_id: self.workspace_id,
            epoch: self.epoch,
            change_head: self.change_head,
            applied_version: self.applied_version,
        }
    }
}

#[derive(Deserialize)]
struct ItemVersionWire(#[serde(with = "trove_ui::item_version_serde")] ItemVersion);

#[derive(Serialize)]
struct CommitSettlementWire {
    command_id: String,
    settled: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "trove_ui::item_version_serde::option"
    )]
    remote_version: Option<ItemVersion>,
}

impl From<CommitSettlementCheck> for CommitSettlementWire {
    fn from(value: CommitSettlementCheck) -> Self {
        Self {
            command_id: value.command_id,
            settled: value.settled,
            remote_version: value.remote_version,
        }
    }
}

#[derive(Serialize)]
struct TargetStatusWire {
    library_node_id: String,
    workspace_id: String,
    library_is_remote: bool,
    remote_sync_configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    remote_sync_node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    management_node_id: Option<String>,
    capabilities: Capabilities,
    read_only_ceiling: bool,
    can_write_views: bool,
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
    Activity,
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
    views: Vec<Weak<TroveUiView>>,
    connections: Vec<Weak<TroveUiConnection>>,
    activities: Vec<Weak<TroveUiActivity>>,
    #[cfg(unix)]
    managements: Vec<Weak<TroveUiManagement>>,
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

    async fn register_view_async(
        &self,
        session_id: String,
        view: &Arc<TroveUiView>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = view.clone();
        let rejected = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            if state.closing {
                true
            } else {
                state
                    .children
                    .retain(|entry| entry.session.strong_count() > 0);
                state.views.retain(|w| w.strong_count() > 0);
                state.children.push(ChildEntry {
                    tag: ChildTag::View { session_id },
                    session: Arc::downgrade(&erased),
                });
                state.views.push(Arc::downgrade(view));
                false
            }
        };
        if rejected {
            let _ = erased.close_erased().await;
            return Err(UiFfiError::Closed);
        }
        Ok(())
    }

    fn try_register_connection(
        &self,
        conn: &Arc<TroveUiConnection>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = conn.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.connections.retain(|w| w.strong_count() > 0);
        state.children.push(ChildEntry {
            tag: ChildTag::Connection,
            session: Arc::downgrade(&erased),
        });
        state.connections.push(Arc::downgrade(conn));
        Ok(())
    }

    fn try_register_activity(
        &self,
        activity: &Arc<TroveUiActivity>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = activity.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.activities.retain(|w| w.strong_count() > 0);
        state.children.push(ChildEntry {
            tag: ChildTag::Activity,
            session: Arc::downgrade(&erased),
        });
        state.activities.push(Arc::downgrade(activity));
        Ok(())
    }

    #[cfg(unix)]
    fn try_register_management(
        &self,
        mgmt: &Arc<TroveUiManagement>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = mgmt.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.managements.retain(|w| w.strong_count() > 0);
        state.children.push(ChildEntry {
            tag: ChildTag::Management,
            session: Arc::downgrade(&erased),
        });
        state.managements.push(Arc::downgrade(mgmt));
        Ok(())
    }

    fn live_views(&self) -> Vec<Arc<TroveUiView>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.views.retain(|w| w.strong_count() > 0);
        state.views.iter().filter_map(Weak::upgrade).collect()
    }

    fn live_connections(&self) -> Vec<Arc<TroveUiConnection>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.connections.retain(|w| w.strong_count() > 0);
        state.connections.iter().filter_map(Weak::upgrade).collect()
    }

    fn live_activities(&self) -> Vec<Arc<TroveUiActivity>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.activities.retain(|w| w.strong_count() > 0);
        state.activities.iter().filter_map(Weak::upgrade).collect()
    }

    #[cfg(unix)]
    fn live_managements(&self) -> Vec<Arc<TroveUiManagement>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.managements.retain(|w| w.strong_count() > 0);
        state.managements.iter().filter_map(Weak::upgrade).collect()
    }

    fn live_action_center(&self) -> Option<Arc<TroveUiActionCenter>> {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.action_center.as_ref().and_then(Weak::upgrade)
    }
}

#[derive(Clone, Debug)]
struct AppTargetState {
    local_management_authorized: bool,
    remote_management_authorized: bool,
    remote_sync_configured: bool,
    remote_sync_node_id: Option<String>,
    management_node_id: Option<String>,
    read_only_ceiling: bool,
    can_write_views: bool,
}

struct RemoteSyncPeer {
    node_id: String,
    _library: Arc<TroveLibrary>,
    core_library: Arc<Library>,
    client: Option<Client>,
}

/// Cross-session coordinator shared weakly/downward by `TroveUiApp` and session drivers
/// without forming `Arc` cycles back to `TroveUiApp`.
struct AppCoordinator {
    node_id: String,
    workspace_id: String,
    library_is_remote: bool,
    core_library: Arc<Library>,
    registry: Arc<ChildRegistry>,
    target_state: Mutex<AppTargetState>,
    tracked_commits: Arc<Mutex<BTreeMap<String, (ItemVersion, bool)>>>,
    remote_sync: tokio::sync::RwLock<Option<RemoteSyncPeer>>,
}

impl AppCoordinator {
    fn capabilities(&self) -> Capabilities {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        Capabilities {
            local_library: true,
            local_management: state.local_management_authorized,
            remote_media: self.library_is_remote || state.remote_sync_configured,
            remote_management: state.remote_management_authorized,
            search_ready: false,
        }
    }

    fn editor_permissions(&self, can_publish_mounts: bool) -> EditorPermissions {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let caps = Capabilities {
            local_library: true,
            local_management: state.local_management_authorized,
            remote_media: self.library_is_remote || state.remote_sync_configured,
            remote_management: state.remote_management_authorized,
            search_ready: false,
        };
        EditorPermissions::from_capabilities(
            caps,
            state.can_write_views && !state.read_only_ceiling,
            can_publish_mounts,
        )
    }

    fn target_status_json(&self) -> Result<String, UiFfiError> {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        let capabilities = Capabilities {
            local_library: true,
            local_management: state.local_management_authorized,
            remote_media: self.library_is_remote || state.remote_sync_configured,
            remote_management: state.remote_management_authorized,
            search_ready: false,
        };
        let wire = TargetStatusWire {
            library_node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            library_is_remote: self.library_is_remote,
            remote_sync_configured: state.remote_sync_configured,
            remote_sync_node_id: state.remote_sync_node_id,
            management_node_id: state.management_node_id,
            capabilities,
            read_only_ceiling: state.read_only_ceiling,
            can_write_views: state.can_write_views,
        };
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    fn is_remote_sync_configured(&self) -> bool {
        self.target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remote_sync_configured
    }

    fn read_only_ceiling(&self) -> bool {
        self.target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .read_only_ceiling
    }

    fn can_write_views(&self) -> bool {
        self.target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .can_write_views
    }

    fn record_tracked_commit(
        &self,
        commit_id: String,
        local_version: ItemVersion,
        remote_sync_configured: bool,
    ) {
        self.tracked_commits
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(commit_id, (local_version, remote_sync_configured));
    }

    fn tracked_sync_records(&self) -> BTreeMap<String, SyncCommitRecord> {
        self.tracked_commits
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .iter()
            .map(|(cid, (ver, remote_sync))| {
                let state = if *remote_sync {
                    SyncCommitState::PendingSync {
                        local_version: ver.clone(),
                    }
                } else {
                    SyncCommitState::LocalSaved {
                        local_version: ver.clone(),
                    }
                };
                (
                    cid.clone(),
                    SyncCommitRecord {
                        commit_id: cid.clone(),
                        state,
                        updated_at_ms: 0,
                    },
                )
            })
            .collect()
    }

    async fn broadcast_connection_intent(&self, intent: ConnectionIntent) {
        let connections = self.registry.live_connections();
        for conn in connections {
            let _ = conn.session.dispatch(intent.clone()).await;
        }
    }

    async fn broadcast_capabilities(&self) {
        let capabilities = self.capabilities();
        self.broadcast_connection_intent(ConnectionIntent::UpdateCapabilities { capabilities })
            .await;
    }

    async fn on_action_receipt(&self, receipt: &CommandReceipt, rating_work_id: Option<String>) {
        let remote_sync = self.is_remote_sync_configured();
        if let Some(intent) = connection_intent_for_action_receipt(receipt, remote_sync) {
            if let ConnectionIntent::RecordLocalWrite {
                ref commit_id,
                ref local_version,
                remote_sync_configured,
            } = intent
            {
                self.record_tracked_commit(
                    commit_id.clone(),
                    local_version.clone(),
                    remote_sync_configured,
                );
            }
            self.broadcast_connection_intent(intent).await;
        }
        // Authoritatively propagate Work rating & Undo changes across all open TroveUiView
        // instances so each view refilters/resorts according to its own predicate & order
        // (removing rated works from `unrated`, inserting/resorting `rated`, preserving playback).
        if let Some(work_id) = rating_work_id
            && (receipt.new_rating100.is_some() || receipt.rating_cleared)
        {
            let views = self.registry.live_views();
            for view in views {
                let _ = view
                    .session
                    .dispatch(ViewIntent::TargetedWorkInvalidated {
                        work_id: work_id.clone(),
                        new_rating100: receipt.new_rating100,
                        removed_from_filter: false,
                    })
                    .await;
            }
        }
    }

    async fn on_view_save(&self, commit_id: String, new_version: ItemVersion) {
        let remote_sync = self.is_remote_sync_configured();
        self.record_tracked_commit(commit_id.clone(), new_version.clone(), remote_sync);
        let intent = connection_intent_for_view_save(commit_id, new_version, remote_sync);
        self.broadcast_connection_intent(intent).await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn on_view_rerandomized(
        &self,
        source_session_id: &str,
        original_view_id: &str,
        source_alias: Option<BuiltinViewAlias>,
        persisted_view_id: Option<&str>,
        updated_spec: &ViewSpec,
        rerandomized_scope: Vec<String>,
        command_id: String,
        new_version: ItemVersion,
    ) {
        self.on_view_save(command_id, new_version).await;
        let effective_view_id = persisted_view_id.unwrap_or(original_view_id);
        let views = self.registry.live_views();
        for view in views {
            let Ok(snap) = view.session.current_view() else {
                continue;
            };
            if snap.session_id == source_session_id {
                continue;
            }
            let same_view = snap.view_id == effective_view_id
                || snap.view_id == original_view_id
                || (source_alias.is_some() && view.canonical_alias() == source_alias);
            if same_view {
                view.record_effective_spec(updated_spec.clone());
                let _ = view
                    .session
                    .dispatch(ViewIntent::DefinitionRefreshed {
                        view_id: effective_view_id.to_owned(),
                        spec: Box::new(updated_spec.clone()),
                        rerandomized_scope: Some(rerandomized_scope.clone()),
                    })
                    .await;
            }
        }
    }

    async fn close_remote_sync(&self) {
        let peer = self.remote_sync.write().await.take();
        if let Some(peer) = peer
            && let Some(client) = peer.client
        {
            client.close().await;
        }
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
    coordinator: Arc<AppCoordinator>,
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
        let core_library = Arc::new(core_lib);
        let registry = ChildRegistry::new();
        let local_management_authorized = library.has_management_sock();
        let library_is_remote = library.is_remote_media();
        let workspace_id = library.workspace_id().to_owned();
        let coordinator = Arc::new(AppCoordinator {
            node_id: normalized_node.clone(),
            workspace_id,
            library_is_remote,
            core_library: core_library.clone(),
            registry: registry.clone(),
            target_state: Mutex::new(AppTargetState {
                local_management_authorized,
                remote_management_authorized: false,
                remote_sync_configured: false,
                remote_sync_node_id: None,
                management_node_id: local_management_authorized
                    .then(|| normalized_node.clone()),
                read_only_ceiling: false,
                can_write_views: true,
            }),
            tracked_commits: Arc::new(Mutex::new(BTreeMap::new())),
            remote_sync: tokio::sync::RwLock::new(None),
        });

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
            core_library,
            ui_client: Arc::new(tokio::sync::Mutex::new(independent_client)),
            node_id: normalized_node,
            command_store,
            closed: AtomicBool::new(false),
            registry,
            coordinator,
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
    /// When `spec_json` is `None`, resolves explicit UUIDs or canonical built-in aliases
    /// (`native`, `imported-file`, `stash`, `rated`, `recent_imports`, `similar`, `subscriptions`)
    /// strictly via `trove_ui::driver::resolve_view_reference` (never matching arbitrary user views).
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
        let (effective_view_id, spec, canonical_alias) = match spec_json {
            Some(json) => {
                let spec: ViewSpec =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                spec.validate().map_err(UiFfiError::from)?;
                let alias = BuiltinViewAlias::from_alias(&view_id);
                (view_id, spec, alias)
            }
            None => {
                let resolved = resolve_view_reference(&self.core_library, &view_id).await?;
                let alias = match resolved.reference {
                    ViewReference::BuiltinAlias { alias } => Some(alias),
                    _ => None,
                };
                (resolved.view_id, resolved.spec, alias)
            }
        };
        self.open_view_session(session_id, effective_view_id, spec, None, canonical_alias)
            .await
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
        let (effective_view_id, spec, canonical_alias) = match spec_json {
            Some(json) => {
                let spec: ViewSpec =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                spec.validate().map_err(UiFfiError::from)?;
                let alias = BuiltinViewAlias::from_alias(&view_id);
                (view_id, spec, alias)
            }
            None => {
                let resolved = resolve_view_reference(&self.core_library, &view_id).await?;
                let alias = match resolved.reference {
                    ViewReference::BuiltinAlias { alias } => Some(alias),
                    _ => None,
                };
                (resolved.view_id, resolved.spec, alias)
            }
        };
        let default_layout = spec.presentation.layout;
        let restore_intent = match context_json {
            Some(ctx_json) if !ctx_json.trim().is_empty() => {
                Some(parse_view_open_context(&ctx_json, default_layout)?)
            }
            _ => None,
        };
        let handle = self
            .open_view_session(session_id, effective_view_id, spec, None, canonical_alias)
            .await?;
        if let Some(intent) = restore_intent {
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
    /// `batch_member_ids` (for `ViewRow.highlighted_member_ids`), and `pending_sync_file_ids`
    /// (for `ViewSnapshot.batch_context.has_pending_sync`), immediately requesting its initial page.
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
        let (spec, ctx) = build_batch_view_context(
            &run_command_id,
            &work_ids,
            &batch_member_ids,
            &pending_sync_file_ids,
        )?;
        self.open_batch_view_inner(session_id, spec, ctx).await
    }

    /// Open a live D06 batch result view directly from a serialized `BatchViewOpenContext` JSON
    /// (e.g. produced by `TroveUiManagement::view_this_batch_context_json()` or
    /// `TroveUiActivity::view_this_batch_context_json()`).
    pub async fn open_batch_view_json(
        &self,
        session_id: String,
        batch_context_json: String,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if session_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("session_id must be non-empty"));
        }
        let ctx: BatchViewOpenContext =
            serde_json::from_str(&batch_context_json).map_err(UiFfiError::invalid_json)?;
        let spec = build_batch_works_view_spec(&ctx.run_command_id, &ctx.work_ids)?;
        self.open_batch_view_inner(session_id, spec, ctx).await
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
        let mut store = Store::new(ActionCenter::from_persisted(persisted));
        if self.coordinator.read_only_ceiling() {
            let _ = store.dispatch(Input::Send(ActionIntent::SetReadOnlyCeiling {
                read_only: true,
            }));
        }
        let driver_lib = self.core_library.clone();
        let driver_store = self.command_store.clone();
        let coordinator = self.coordinator.clone();
        let session = FactSession::start_from_store(
            store,
            |_: &ActionCenterSnapshot| 0,
            |view, _| serde_json::to_string(view),
            |_| false,
            WorkFactMode::FactsOnly,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let st = driver_store.clone();
                let coord = coordinator.clone();
                let rating_work_id = match &work {
                    ActionWork::ExecuteWorkRating { work_id, .. } => Some(work_id.clone()),
                    ActionWork::ReconcileCommand {
                        action_key,
                        target_entity_id,
                        ..
                    } if matches!(
                        action_key.as_str(),
                        "work.rate" | "work.clearRating" | "work.clear_rating"
                    ) =>
                    {
                        Some(target_entity_id.clone())
                    }
                    _ => None,
                };
                async move {
                    let reply = execute_action_work_with_store(&lib, &*st, work).await;
                    match &reply {
                        ActionReply::Succeeded { receipt, .. } => {
                            coord.on_action_receipt(receipt, rating_work_id).await;
                        }
                        ActionReply::Reconciled {
                            outcome: ReconcileOutcome::ConfirmedSucceeded { receipt },
                            ..
                        } => {
                            coord.on_action_receipt(receipt, rating_work_id).await;
                        }
                        _ => {}
                    }
                    Some(reply)
                }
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

    /// Open a live `ViewEditorSession` for an existing persisted `trove:view` ID, a canonical
    /// built-in alias, or a fresh Works view draft (`existing_view_id = None`).
    ///
    /// Derives least-privilege `EditorPermissions::from_capabilities(...)` strictly from the
    /// live library/management authorization state so management actions and mount publication
    /// cannot be bound without active management authorization.
    pub async fn open_view_editor(
        &self,
        existing_view_id: Option<String>,
        can_publish_mounts: bool,
    ) -> Result<Arc<TroveUiViewEditor>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let permissions = self.coordinator.editor_permissions(can_publish_mounts);
        let initial = match existing_view_id {
            Some(view_ref) => {
                if view_ref.trim().is_empty() {
                    return Err(UiFfiError::invalid_input(
                        "existing_view_id must be non-empty when provided",
                    ));
                }
                let resolved = resolve_view_reference(&self.core_library, &view_ref).await?;
                match resolved.persisted_item_id {
                    Some(item_id) => {
                        let (record, version) =
                            read_consistent_view_record(&self.core_library, &item_id).await?;
                        ViewEditorSession::from_record(&record, Some(version), permissions)
                    }
                    None => ViewEditorSession::for_new_spec(resolved.spec, permissions),
                }
            }
            None => {
                let mut template = resolve_view_reference(&self.core_library, "recent_imports")
                    .await?
                    .spec;
                template.name = "Untitled View".into();
                template.mount = None;
                ViewEditorSession::for_new_spec(template, permissions)
            }
        };

        let driver_lib = self.core_library.clone();
        let coordinator = self.coordinator.clone();
        let session = FactSession::start(
            initial,
            |_: &ViewEditorSnapshot| 0,
            WorkFactMode::FactsOnly,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let coord = coordinator.clone();
                let save_cmd_id = match &work {
                    ViewEditorWork::SaveView { command_id, .. }
                    | ViewEditorWork::SaveAsView { command_id, .. } => Some(command_id.clone()),
                    ViewEditorWork::RunIsolatedPreview { .. } => None,
                };
                async move {
                    let reply = execute_view_editor_work(&lib, work).await;
                    match &reply {
                        ViewEditorReply::Saved {
                            record,
                            new_version,
                        }
                        | ViewEditorReply::SavedAs {
                            record,
                            new_version,
                        } => {
                            let commit_id = save_cmd_id
                                .filter(|id| !id.trim().is_empty())
                                .unwrap_or_else(|| format!("view:save:{}", record.item_id));
                            coord.on_view_save(commit_id, new_version.clone()).await;
                        }
                        _ => {}
                    }
                    Some(reply)
                }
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

        let session = Arc::new(FactSession::start_with_pending_work(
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
        )?);

        // Background Rust bridge for:
        // 1) Automatic `SequenceBoundaryRequested` continuation via `fulfill_media_stage_boundary_request` (B03)
        // 2) Automatic `WorkspaceIntent::UpdateMediaStageState` forwarding when bound to a workspace (B04/B05)
        let sequence_page_limit = Arc::new(AtomicU32::new(VIEW_PAGE_SIZE));
        let workspace_binding: WorkspaceStageBindingSlot = Arc::new(Mutex::new(None));
        let workspace_notify = Arc::new(Notify::new());
        let bridge_cancel = CancellationToken::new();

        let bridge_stop = bridge_cancel.clone();
        let bridge_session = session.clone();
        let bridge_core = self.core_library.clone();
        let bridge_limit = sequence_page_limit.clone();
        let bridge_ws = workspace_binding.clone();
        let bridge_ws_notify = workspace_notify.clone();
        let bridge_pane_id = pane_id.clone();
        let mut fact_rx = session.fact_sender().subscribe();
        let mut view_rx = session.subscribe_views();

        let bridge_task = rust_runtime::spawn(async move {
            let mut last_synced: Option<(String, String, MediaItemKind, bool, u64)> = None;
            loop {
                tokio::select! {
                    biased;
                    _ = bridge_stop.cancelled() => break,
                    fact_res = fact_rx.recv() => match fact_res {
                        Ok(event) if event.kind == "sequence_boundary_requested" => {
                            if let Ok(fact @ MediaStageFact::SequenceBoundaryRequested { .. }) =
                                serde_json::from_str::<MediaStageFact>(&event.json)
                            {
                                let (seq_session_id, query_generation) = bridge_session
                                    .current_view()
                                    .ok()
                                    .and_then(|v| {
                                        v.current_target
                                            .map(|t| (t.session_id, t.query_generation))
                                    })
                                    .unwrap_or_else(|| (bridge_pane_id.clone(), 1));
                                let limit = bridge_limit.load(Ordering::Acquire).clamp(1, 128);
                                let fulfilled = tokio::select! {
                                    biased;
                                    _ = bridge_stop.cancelled() => break,
                                    intent = fulfill_media_stage_boundary_request(
                                        &bridge_core,
                                        &seq_session_id,
                                        query_generation,
                                        &fact,
                                        limit,
                                    ) => intent,
                                };
                                if let Some(intent) = fulfilled {
                                    let _ = bridge_session.dispatch(intent).await;
                                }
                            }
                        }
                        Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    changed = view_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        sync_media_stage_binding(&bridge_session, &bridge_ws, &mut last_synced).await;
                    }
                    _ = bridge_ws_notify.notified() => {
                        sync_media_stage_binding(&bridge_session, &bridge_ws, &mut last_synced).await;
                    }
                }
            }
        });

        let handle = Arc::new(TroveUiMediaStage {
            session,
            active_media,
            core_library: self.core_library.clone(),
            sequence_page_limit,
            workspace_binding,
            workspace_notify,
            bridge_cancel,
            bridge_task: Mutex::new(Some(bridge_task)),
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
        let prior_commits: Vec<(String, ItemVersion, bool)> = self
            .coordinator
            .tracked_commits
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .iter()
            .map(|(cid, (ver, remote_sync))| (cid.clone(), ver.clone(), *remote_sync))
            .collect();
        for (commit_id, local_version, remote_sync_configured) in prior_commits {
            let _ = store.dispatch(Input::Send(ConnectionIntent::RecordLocalWrite {
                commit_id,
                local_version,
                remote_sync_configured,
            }));
        }

        let session = FactSession::start_from_store(
            store,
            |v: &ConnectionSnapshot| v.route_generation,
            |view, _| serde_json::to_string(view),
            |_| false,
            WorkFactMode::EmitOrderedWork,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let bound_node_id = bound_node_id.clone();
                let bound_workspace_id = bound_workspace_id.clone();
                let coord = coordinator.clone();
                async move {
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
                    Some(reply)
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

    /// Open a portable `TroveUiActivity` session (available on BOTH native and `wasm32-unknown-unknown`)
    /// with honest management capability state.
    ///
    /// Executes `CheckLocalFileVisibility` directly against Rust's local `Library` (including
    /// Web OPFS SQLite), while retaining remote management RPC directives (`ListJobs`,
    /// `StartWatchJobProgress`, `PauseJob`, `ResumeJob`, `CancelJob`, `ListJobResults`, etc.) in
    /// `pending_work` / `facts()` for host completion via `complete_work_json`.
    pub fn open_activity(
        &self,
        management_node_id: Option<String>,
        can_control_jobs: Option<bool>,
    ) -> Result<Arc<TroveUiActivity>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let effective_node = management_node_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                self.coordinator
                    .target_state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .management_node_id
                    .clone()
                    .unwrap_or_else(|| self.node_id.clone())
            });
        let caps = self.coordinator.capabilities();
        let authorized_control = caps.local_management || caps.remote_management;
        let effective_control = can_control_jobs
            .map(|requested| requested && authorized_control)
            .unwrap_or(authorized_control);
        let can_control_flag = Arc::new(AtomicBool::new(effective_control));
        let ser_can_control = can_control_flag.clone();
        let core_lib = self.core_library.clone();

        let initial = ActivitySession::new(effective_node, self.library.workspace_id())
            .with_management_control(effective_control);
        let session = FactSession::start_with_pending_work(
            initial,
            |_: &ActivitySnapshot| 0,
            move |view, pending_work| {
                serialize_activity_snapshot(
                    view,
                    pending_work,
                    ser_can_control.load(Ordering::Acquire),
                )
            },
            is_activity_host_work,
            WorkFactMode::EmitWorkWithTaskId,
            move |_id, work, cancel| {
                let lib = core_lib.clone();
                async move {
                    match work {
                        ActivityWork::CheckLocalFileVisibility {
                            run_command_id,
                            file_ids,
                            ..
                        } => {
                            let visible_file_to_works =
                                check_local_files_visibility(&lib, file_ids).await;
                            Some(ActivityReply::LocalFileVisibilityChecked {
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
                            cancel.cancelled().await;
                            None
                        }
                    }
                }
            },
        )?;
        let handle = Arc::new(TroveUiActivity {
            session,
            can_control_jobs: can_control_flag,
        });
        self.registry.try_register_activity(&handle)?;
        Ok(handle)
    }

    /// Resolve any view reference (persisted UUID or canonical built-in sidebar alias) strictly
    /// via `trove_ui::driver::resolve_view_reference`, returning JSON
    /// `{"view_id": "...", "persisted_item_id": "...", "spec": {...}}`.
    pub async fn resolve_view_reference_json(&self, view_ref: String) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let resolved = resolve_view_reference(&self.core_library, &view_ref).await?;
        let wire = ResolvedViewReferenceWire {
            view_id: resolved.view_id,
            persisted_item_id: resolved.persisted_item_id,
            spec: resolved.spec,
        };
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Resolve a full Rust-backed `MediaSequenceWindow` + anchored `(group_index, member_index)`
    /// from any `MediaSequenceSource` JSON (`view`, `search`, `directory`, `similar_cluster`,
    /// or `batch`), including all visible content members of every Work and continuation cursors (B03).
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

    /// Resolve a full Rust-backed `MediaSequenceWindow` for any `MediaSequenceSource` JSON and
    /// immediately dispatch `MediaStageIntent::OpenPagedSequence` into `stage`, configuring
    /// automatic cross-page boundary continuation (B03).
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

    /// Resolve a full Rust-backed `MediaSequenceWindow` directly from an active `TroveUiView`
    /// (automatically supporting Works/Similar Views, active Search results, Directory mounts, and
    /// D06 Batch views) and open it in `stage` with seamless cross-page boundary continuation (B03).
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

    /// Return the live dual-target routing & authorization status JSON (`library_node_id`,
    /// `remote_sync_configured`, `remote_sync_node_id`, `management_node_id`, `capabilities`,
    /// `read_only_ceiling`, `can_write_views`).
    pub fn target_status_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.target_status_json()
    }

    /// Attach a distinct paired remote sync `TroveLibrary` (e.g. NAS peer) independently from
    /// this app's primary local SQLite/daemon `TroveLibrary` (E01 dual-target wiring).
    ///
    /// Local browsing, rating, and view editing continue seamlessly if the remote peer disconnects;
    /// local commits are marked `PendingSync` while configured and can be promoted to
    /// `RemoteConfirmed` via `TroveUiConnection::poll_remote_watermarks()`.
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
        if remote_node == self.node_id.trim() || Arc::ptr_eq(&self.library, &remote_library) {
            return Err(UiFfiError::FailedPrecondition {
                message: "remote sync peer must have a distinct node_id and library instance"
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
        let (remote_core, independent_client) = remote_library.core_library();
        let previous = {
            let mut slot = self.coordinator.remote_sync.write().await;
            slot.replace(RemoteSyncPeer {
                node_id: remote_node.to_owned(),
                _library: remote_library,
                core_library: Arc::new(remote_core),
                client: independent_client,
            })
        };
        if let Some(prev) = previous
            && let Some(client) = prev.client
        {
            client.close().await;
        }
        {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.remote_sync_configured = true;
            state.remote_sync_node_id = Some(remote_node.to_owned());
        }
        self.coordinator.broadcast_capabilities().await;
        self.coordinator.target_status_json()
    }

    /// Detach any configured remote sync peer without disturbing local library browsing or writes.
    pub async fn detach_remote_sync_library(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.close_remote_sync().await;
        {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.remote_sync_configured = false;
            state.remote_sync_node_id = None;
        }
        self.coordinator.broadcast_capabilities().await;
        self.coordinator.target_status_json()
    }

    /// Update explicit local/remote management authorization state (useful across both native
    /// dual-target transitions and `wasm32` web hosts), broadcasting updated capabilities to live
    /// `TroveUiConnection` and `TroveUiActivity` sessions and updating least-privilege
    /// `ViewEditor` permissions for subsequent editor opens.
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
        {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.local_management_authorized = local_management;
            state.remote_management_authorized = remote_management;
            state.management_node_id = if local_management || remote_management {
                normalized_mgmt_node
                    .or_else(|| state.management_node_id.clone())
                    .or_else(|| local_management.then(|| self.node_id.clone()))
            } else {
                None
            };
        }
        let can_control = local_management || remote_management;
        self.coordinator.broadcast_capabilities().await;
        for activity in self.registry.live_activities() {
            let _ = activity.set_management_capabilities(can_control).await;
        }
        self.coordinator.target_status_json()
    }

    /// Enforce or lift a read-only ceiling across this `TroveUiApp`, propagating immediately to
    /// all live `TroveUiView` sessions, the shared `TroveUiActionCenter`, and subsequent
    /// `open_view_editor` permission checks (E05/G02).
    pub async fn set_read_only_ceiling(&self, read_only: bool) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.read_only_ceiling = read_only;
        }
        for view in self.registry.live_views() {
            let _ = view.set_read_only_ceiling(read_only).await;
        }
        if let Some(ac) = self.registry.live_action_center() {
            let _ = ac
                .session
                .dispatch(ActionIntent::SetReadOnlyCeiling { read_only })
                .await;
        }
        self.coordinator.target_status_json()
    }

    /// Update whether this `TroveUiApp` holds view-definition write authorization, propagating
    /// immediately to all live `TroveUiView` sessions and subsequent `open_view_editor` calls.
    pub async fn set_write_authorization(
        &self,
        can_write_views: bool,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.can_write_views = can_write_views;
        }
        for view in self.registry.live_views() {
            let _ = view.set_write_authorization(can_write_views).await;
        }
        self.coordinator.target_status_json()
    }

    /// Resume a paused management job by `run_command_id` through the active attached management
    /// or activity session (C04/D05).
    pub async fn resume_job(&self, run_command_id: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        #[cfg(unix)]
        if let Some(mgmt) = self.registry.live_managements().into_iter().last() {
            return mgmt.resume_job(run_command_id).await;
        }
        if let Some(activity) = self.registry.live_activities().into_iter().last() {
            return activity.resume_job(run_command_id).await;
        }
        Err(UiFfiError::FailedPrecondition {
            message: "no active management or activity session attached".into(),
        })
    }

    /// Return combined builtin + persisted `trove:view` specs JSON (`{"builtin": [...], "persisted": [...]}`)
    /// for sidebar navigation and the view editor.
    ///
    /// Resolves every built-in preset strictly through `trove_ui::driver::resolve_view_reference`
    /// so user-created views with matching names or sources can NEVER hijack canonical built-in IDs.
    pub async fn list_views_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let persisted = match list_persisted_views(&self.core_library).await {
            Ok(records) => records,
            Err(err)
                if matches!(err.code, ErrorCode::NotFound | ErrorCode::FailedPrecondition) =>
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
                let resolved =
                    resolve_view_reference(&self.core_library, alias.canonical_id()).await?;
                preset.spec = resolved.spec;
            }
        }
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
                let coordinator = self.coordinator.clone();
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
        let on_close_coord = self.coordinator.clone();
        let library_has_local_sock = self.library.has_management_sock();
        let on_close: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            let mut state = on_close_coord
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.local_management_authorized = library_has_local_sock;
            if !state.local_management_authorized && !state.remote_management_authorized {
                state.management_node_id = None;
            }
            drop(state);
            let broadcast_coord = on_close_coord.clone();
            let _ = rust_runtime::spawn(async move {
                broadcast_coord.broadcast_capabilities().await;
            });
        });
        let inner = management::ManagementInner::start(
            self.node_id.clone(),
            workspace_id,
            Arc::new(backend),
            Some(client_handle),
            Some(self.core_library.clone()),
            Some(on_close),
        )?;
        let handle = Arc::new(TroveUiManagement { inner });
        self.registry.try_register_management(&handle)?;
        {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.local_management_authorized = true;
            state.management_node_id = Some(self.node_id.clone());
        }
        let broadcast_coord = self.coordinator.clone();
        let _ = rust_runtime::spawn(async move {
            broadcast_coord.broadcast_capabilities().await;
        });
        Ok(handle)
    }

    /// Attach a live `TroveUiManagement` session over an active direct paired HTTPS Library
    /// connection using an explicit separate NAS management authorization token.
    pub fn attach_management_paired(
        &self,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiManagement>, UiFfiError> {
        self.attach_management_paired_inner(
            self.node_id.clone(),
            &self.library,
            management_token,
            workspace_id,
        )
    }

    /// Attach a live `TroveUiManagement` session targeting a separate paired HTTPS `TroveLibrary`
    /// (e.g. remote NAS execution node) independently of this app's local SQLite/daemon Library (E01).
    pub fn attach_management_paired_library(
        &self,
        management_node_id: String,
        paired_library: Arc<TroveLibrary>,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiManagement>, UiFfiError> {
        if management_node_id.trim().is_empty() || management_node_id.contains('\0') {
            return Err(UiFfiError::invalid_input(
                "management_node_id must be non-empty and valid",
            ));
        }
        if paired_library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        self.attach_management_paired_inner(
            management_node_id.trim().to_owned(),
            &paired_library,
            management_token,
            workspace_id,
        )
    }
}

#[cfg(unix)]
impl TroveUiApp {
    fn attach_management_paired_inner(
        &self,
        management_node_id: String,
        paired_library: &TroveLibrary,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if !crate::library::valid_scope_pub(&workspace_id) || management_token.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "invalid workspace_id or management_token",
            ));
        }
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
        let on_close_coord = self.coordinator.clone();
        let on_close: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            let mut state = on_close_coord
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.remote_management_authorized = false;
            state.management_node_id = state
                .local_management_authorized
                .then(|| on_close_coord.node_id.clone());
            drop(state);
            let broadcast_coord = on_close_coord.clone();
            let _ = rust_runtime::spawn(async move {
                broadcast_coord.broadcast_capabilities().await;
            });
        });
        let inner = management::ManagementInner::start(
            management_node_id.clone(),
            workspace_id,
            Arc::new(backend),
            None,
            Some(self.core_library.clone()),
            Some(on_close),
        )?;
        let handle = Arc::new(TroveUiManagement { inner });
        self.registry.try_register_management(&handle)?;
        {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.remote_management_authorized = true;
            state.management_node_id = Some(management_node_id);
        }
        let broadcast_coord = self.coordinator.clone();
        let _ = rust_runtime::spawn(async move {
            broadcast_coord.broadcast_capabilities().await;
        });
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
            .open_view_session(session_id, view_id, spec, Some(ctx), None)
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
        batch_context: Option<BatchViewOpenContext>,
        canonical_alias: Option<BuiltinViewAlias>,
    ) -> Result<Arc<TroveUiView>, UiFfiError> {
        let initial_view_id = view_id.clone();
        let effective_spec = Arc::new(Mutex::new(spec.clone()));
        let directory_mount: Arc<Mutex<Option<DirectoryMountContext>>> = Arc::new(Mutex::new(None));
        let mut initial = ViewSession::new(session_id.clone(), view_id, spec)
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

        let session = Arc::new(FactSession::start(
            initial,
            |v: &ViewSnapshot| v.generation,
            WorkFactMode::FactsOnly,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let spec_slot = drv_spec.clone();
                let mount_slot = drv_mount.clone();
                let coord = drv_coord.clone();
                let src_session_id = drv_session_id.clone();
                let src_view_id = drv_view_id.clone();
                if let ViewWork::QueryPage { ref spec, .. } = work {
                    *spec_slot.lock().unwrap_or_else(|err| err.into_inner()) = (**spec).clone();
                }
                async move {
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
                    Some(reply)
                }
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
            effective_spec,
            directory_mount,
            canonical_alias,
            watch_cancel,
            watch_task: Mutex::new(Some(watch_task)),
        });
        self.registry
            .register_view_async(session_id, &handle)
            .await?;
        Ok(handle)
    }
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

    /// Forward a `TroveUiMediaStage`'s live binding (`media_kind`, `position_ms`, `is_playing`)
    /// into this workspace via `WorkspaceIntent::UpdateMediaStageState` so Image -> Video
    /// transitions update workspace audio ownership and persist/restore pause positions (B04/B05).
    pub async fn update_media_stage_state(
        &self,
        tab_id: String,
        stage: Arc<TroveUiMediaStage>,
        activate_audio: bool,
    ) -> Result<Option<UiSnapshotEnvelope>, UiFfiError> {
        if tab_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("tab_id must be non-empty"));
        }
        let view = stage.session.current_view()?;
        let Some(intent) = view.to_workspace_stage_update(tab_id, activate_audio) else {
            return Ok(None);
        };
        self.session.dispatch(intent).await.map(Some)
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
    effective_spec: Arc<Mutex<ViewSpec>>,
    directory_mount: Arc<Mutex<Option<DirectoryMountContext>>>,
    canonical_alias: Option<BuiltinViewAlias>,
    watch_cancel: CancellationToken,
    watch_task: Mutex<Option<TaskHandle<()>>>,
}

impl TroveUiView {
    fn canonical_alias(&self) -> Option<BuiltinViewAlias> {
        self.canonical_alias
    }

    fn record_effective_spec(&self, spec: ViewSpec) {
        *self
            .effective_spec
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = spec;
    }

    fn media_sequence_source(&self) -> Result<(String, u64, MediaSequenceSource), UiFfiError> {
        let snap = self.session.current_view()?;
        let spec = self
            .effective_spec
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        let source = if snap.search.is_active && !snap.search.query_text.trim().is_empty() {
            MediaSequenceSource::Search {
                query_text: snap.search.query_text.clone(),
                scope: ItemQueryScope::All,
            }
        } else if let Some(ctx) = snap.batch_context.clone() {
            MediaSequenceSource::Batch {
                context: Box::new(ctx),
                spec: Box::new(spec),
                scope: ItemQueryScope::All,
                read_version: snap.read_version.clone(),
            }
        } else if matches!(spec.source, ViewSource::Directory { .. })
            && let Some(mount) = self
                .directory_mount
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .clone()
        {
            let directory_key = snap
                .column_navigator
                .as_ref()
                .and_then(|nav| nav.columns.last())
                .and_then(|col| col.directory_key.clone())
                .unwrap_or_else(|| mount.effective_root.clone());
            MediaSequenceSource::Directory {
                view_id: snap.view_id.clone(),
                mount: Box::new(mount),
                directory_key,
                scope: ItemQueryScope::All,
            }
        } else {
            MediaSequenceSource::View {
                view_id: snap.view_id.clone(),
                spec: Box::new(spec),
                scope: ItemQueryScope::All,
                read_version: snap.read_version.clone(),
                batch_member_ids: Vec::new(),
            }
        };
        Ok((snap.session_id, snap.generation, source))
    }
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
        match &intent {
            ViewIntent::ChangeQuery { spec, .. }
            | ViewIntent::SaveDefinition { spec }
            | ViewIntent::DefinitionRefreshed { spec, .. } => {
                self.record_effective_spec((**spec).clone());
            }
            _ => {}
        }
        self.session.dispatch(intent).await
    }

    /// Trigger a view toolbar or row action (e.g. `"view.rerandomize"` with optional
    /// `payload_json = "{\"order_index\":0}"`), enforcing read-only/write-auth gating, persisting
    /// to `ViewStore`, propagating to sibling views, and updating `ConnectionSession` watermarks (G02/E05).
    pub async fn run_action_json(
        &self,
        action_key: String,
        row_id: Option<String>,
        command_id: String,
        payload_json: Option<String>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if action_key.trim().is_empty() || command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "action_key and command_id must be non-empty",
            ));
        }
        let payload = match payload_json {
            Some(json) if !json.trim().is_empty() => {
                serde_json::from_str::<serde_json::Value>(&json)
                    .map_err(UiFfiError::invalid_json)?
            }
            _ => serde_json::Value::Null,
        };
        self.session
            .dispatch(ViewIntent::RunAction {
                action_key,
                row_id,
                command_id,
                payload,
            })
            .await
    }

    /// Enforce or lift a read-only ceiling on this `ViewSession` (blocks `"view.rerandomize"`
    /// before emitting any durable write work).
    pub async fn set_read_only_ceiling(
        &self,
        read_only: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session
            .dispatch(ViewIntent::SetReadOnlyCeiling { read_only })
            .await
    }

    /// Update whether this `ViewSession` holds view-definition write authorization.
    pub async fn set_write_authorization(
        &self,
        can_write_views: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session
            .dispatch(ViewIntent::SetWriteAuthorization { can_write_views })
            .await
    }

    /// Build the exact Rust `MediaSequenceSource` JSON reflecting this view's active mode
    /// (`view`, `search`, `directory`, or `batch`) for passing to `resolve_media_sequence_json`
    /// or `open_media_sequence` (B03).
    pub fn media_sequence_source_json(&self) -> Result<String, UiFfiError> {
        let (_, _, source) = self.media_sequence_source()?;
        serde_json::to_string(&source).map_err(UiFfiError::serialization)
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

struct WorkspaceStageBinding {
    workspace: Weak<TroveUiWorkspace>,
    tab_id: String,
    activate_audio_on_transition: bool,
}

type WorkspaceStageBindingSlot = Arc<Mutex<Option<WorkspaceStageBinding>>>;

async fn sync_media_stage_binding(
    stage_session: &Arc<FactSession<MediaStageSession>>,
    binding_slot: &WorkspaceStageBindingSlot,
    last_synced: &mut Option<(String, String, MediaItemKind, bool, u64)>,
) {
    let binding = {
        let guard = binding_slot.lock().unwrap_or_else(|err| err.into_inner());
        guard.as_ref().and_then(|b| {
            b.workspace
                .upgrade()
                .map(|ws| (ws, b.tab_id.clone(), b.activate_audio_on_transition))
        })
    };
    let Some((workspace, tab_id, activate_audio_on_transition)) = binding else {
        return;
    };
    let Ok(snap) = stage_session.current_view() else {
        return;
    };
    let Some(target) = snap.current_target.as_ref() else {
        return;
    };
    let is_playing = matches!(snap.playback_state, PlaybackState::Playing);
    let next_sig = (
        tab_id.clone(),
        target.file_id.clone(),
        target.media_kind,
        is_playing,
        snap.position_ms,
    );
    if last_synced.as_ref() == Some(&next_sig) {
        return;
    }
    let kind_changed_to_audible = last_synced
        .as_ref()
        .is_some_and(|(_, _, prev_kind, _, _)| {
            !prev_kind.supports_audio() && target.media_kind.supports_audio()
        });
    let activate_audio = activate_audio_on_transition && kind_changed_to_audible;
    if let Some(intent) = snap.to_workspace_stage_update(tab_id, activate_audio)
        && workspace.session.dispatch(intent).await.is_ok()
    {
        *last_synced = Some(next_sig);
    }
}

#[derive(uniffi::Object)]
pub struct TroveUiMediaStage {
    session: Arc<FactSession<MediaStageSession>>,
    active_media: ActiveStageMedia,
    core_library: Arc<Library>,
    sequence_page_limit: Arc<AtomicU32>,
    workspace_binding: WorkspaceStageBindingSlot,
    workspace_notify: Arc<Notify>,
    bridge_cancel: CancellationToken,
    bridge_task: Mutex<Option<TaskHandle<()>>>,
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

    /// Resolve a full Rust-backed `MediaSequenceWindow` from `source_json` (`view`, `search`,
    /// `directory`, `similar_cluster`, or `batch`) and open it on this stage with automatic
    /// cross-page boundary continuation (B03).
    #[allow(clippy::too_many_arguments)]
    pub async fn open_media_sequence(
        &self,
        session_id: String,
        query_generation: u64,
        source_json: String,
        anchor_row_id: Option<String>,
        anchor_member_index: Option<u32>,
        anchor_file_id: Option<String>,
        page_limit: Option<u32>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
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
        self.sequence_page_limit.store(limit, Ordering::Release);
        self.session
            .dispatch(MediaStageIntent::OpenPagedSequence {
                window: Box::new(resolved.window),
                group_index: resolved.group_index,
                member_index: resolved.member_index,
            })
            .await
    }

    /// Bind this media stage to a `TroveUiWorkspace` tab so media-kind transitions (Image <-> Video),
    /// playback changes, and pause positions automatically dispatch `WorkspaceIntent::UpdateMediaStageState`
    /// without creating an `Arc` cycle (B04/B05).
    pub fn bind_workspace(
        &self,
        workspace: Arc<TroveUiWorkspace>,
        tab_id: String,
        activate_audio_on_transition: bool,
    ) -> Result<(), UiFfiError> {
        if tab_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("tab_id must be non-empty"));
        }
        *self
            .workspace_binding
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(WorkspaceStageBinding {
            workspace: Arc::downgrade(&workspace),
            tab_id,
            activate_audio_on_transition,
        });
        self.workspace_notify.notify_one();
        Ok(())
    }

    /// Detach automatic workspace state forwarding for this media stage.
    pub fn unbind_workspace(&self) {
        *self
            .workspace_binding
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = None;
    }

    /// Build the exact serialized `WorkspaceIntent::UpdateMediaStageState` JSON for this stage's
    /// current target, `media_kind`, `position_ms`, and playback state (B04/B05).
    pub fn workspace_stage_update_json(
        &self,
        tab_id: String,
        activate_audio: bool,
    ) -> Result<Option<String>, UiFfiError> {
        if tab_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("tab_id must be non-empty"));
        }
        let view = self.session.current_view()?;
        match view.to_workspace_stage_update(tab_id, activate_audio) {
            Some(intent) => serde_json::to_string(&intent)
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
    }

    /// Synchronously forward this stage's live binding (`media_kind`, `position_ms`, `is_playing`)
    /// into `workspace` via `WorkspaceIntent::UpdateMediaStageState` and await the updated
    /// workspace snapshot (B04/B05).
    pub async fn sync_to_workspace(
        &self,
        workspace: Arc<TroveUiWorkspace>,
        tab_id: String,
        activate_audio: bool,
    ) -> Result<Option<UiSnapshotEnvelope>, UiFfiError> {
        if tab_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("tab_id must be non-empty"));
        }
        let view = self.session.current_view()?;
        let Some(intent) = view.to_workspace_stage_update(tab_id, activate_audio) else {
            return Ok(None);
        };
        workspace.session.dispatch(intent).await.map(Some)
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
                self.bridge_cancel.cancel();
                let bridge = self
                    .bridge_task
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .take();
                if let Some(handle) = bridge {
                    handle.cancel();
                    let _ = handle.wait().await;
                }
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
        self.bridge_cancel.cancel();
        if let Some(handle) = self
            .bridge_task
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        {
            handle.cancel();
        }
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
    has_prev_page: bool,
    has_next_page: bool,
    loading_boundary: bool,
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
        has_prev_page: view.has_prev_page,
        has_next_page: view.has_next_page,
        loading_boundary: view.loading_boundary,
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
    coordinator: Arc<AppCoordinator>,
}

impl TroveUiConnection {
    async fn apply_remote_confirmation_intent(
        &self,
        before: &ConnectionSnapshot,
        intent: ConnectionIntent,
    ) -> Result<Vec<String>, UiFfiError> {
        let candidate_ids = match &intent {
            ConnectionIntent::ConfirmRemoteWatermark { commit_ids, .. } => commit_ids.clone(),
            _ => Vec::new(),
        };
        let already_confirmed: BTreeSet<&str> = before
            .sync_commits
            .iter()
            .filter_map(|(id, rec)| {
                matches!(rec.state, SyncCommitState::RemoteConfirmed { .. }).then_some(id.as_str())
            })
            .collect();
        self.session.dispatch(intent).await?;
        let after = self.session.current_view()?;
        Ok(candidate_ids
            .into_iter()
            .filter(|id| {
                !already_confirmed.contains(id.as_str())
                    && after
                        .sync_commits
                        .get(id)
                        .is_some_and(|rec| matches!(rec.state, SyncCommitState::RemoteConfirmed { .. }))
            })
            .collect())
    }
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
        if let ConnectionIntent::RecordLocalWrite {
            ref commit_id,
            ref local_version,
            remote_sync_configured,
        } = intent
        {
            self.coordinator.record_tracked_commit(
                commit_id.clone(),
                local_version.clone(),
                remote_sync_configured,
            );
        }
        self.session.dispatch(intent).await
    }

    /// Query this library's live CRDT sync watermark snapshot JSON (`node_id`, `workspace_id`,
    /// `epoch`, `change_head`, `applied_version`, `watermark_token`).
    pub async fn local_sync_watermark_json(&self) -> Result<String, UiFfiError> {
        let snap = query_library_sync_watermark(
            self.coordinator.node_id.clone(),
            &self.coordinator.core_library,
        )
        .await?;
        serde_json::to_string(&SyncWatermarkWire::from_snapshot(&snap))
            .map_err(UiFfiError::serialization)
    }

    /// Record a locally committed write into this connection's watermark tracker (and app-wide
    /// coordinator), starting as `LocalSaved` or `PendingSync` (NEVER `RemoteConfirmed`).
    pub async fn record_local_write_json(
        &self,
        commit_id: String,
        local_version_json: String,
        remote_sync_configured: Option<bool>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if commit_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("commit_id must be non-empty"));
        }
        let ItemVersionWire(local_version) =
            serde_json::from_str(&local_version_json).map_err(UiFfiError::invalid_json)?;
        let remote_sync = remote_sync_configured
            .unwrap_or_else(|| self.coordinator.is_remote_sync_configured());
        self.coordinator
            .record_tracked_commit(commit_id.clone(), local_version.clone(), remote_sync);
        self.session
            .dispatch(ConnectionIntent::RecordLocalWrite {
                commit_id,
                local_version,
                remote_sync_configured: remote_sync,
            })
            .await
    }

    /// Check whether `command_id` has causally settled against this library's live CRDT
    /// `applied_version`, returning JSON `{"command_id", "settled", "remote_version"}`.
    pub async fn check_commit_settled_json(&self, command_id: String) -> Result<String, UiFfiError> {
        if command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("command_id must be non-empty"));
        }
        let local_version = self
            .session
            .current_view()
            .ok()
            .and_then(|v| {
                v.sync_commits
                    .get(&command_id)
                    .map(|c| c.state.local_version().clone())
            })
            .or_else(|| {
                self.coordinator
                    .tracked_commits
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .get(&command_id)
                    .map(|(v, _)| v.clone())
            });
        let check = check_commit_settled(
            &self.coordinator.core_library,
            &command_id,
            local_version.as_ref(),
        )
        .await?;
        serde_json::to_string(&CommitSettlementWire::from(check)).map_err(UiFfiError::serialization)
    }

    /// Confirm local commits against a distinct remote peer's `SyncWatermarkSnapshot` JSON
    /// (requiring a distinct `node_id` and matching `(workspace_id, epoch)`), returning ONLY the
    /// commit IDs that actually transitioned to `RemoteConfirmed`.
    pub async fn confirm_remote_watermark_json(
        &self,
        remote_watermark_json: String,
    ) -> Result<Vec<String>, UiFfiError> {
        let remote_wire: SyncWatermarkWire =
            serde_json::from_str(&remote_watermark_json).map_err(UiFfiError::invalid_json)?;
        let remote_wm = remote_wire.into_snapshot();
        let before = self.session.current_view()?;
        let local_wm = query_library_sync_watermark(
            self.coordinator.node_id.clone(),
            &self.coordinator.core_library,
        )
        .await?;
        let Some(intent) = confirm_remote_watermark_snapshot(&local_wm, &remote_wm, &before)?
        else {
            return Ok(Vec::new());
        };
        self.apply_remote_confirmation_intent(&before, intent).await
    }

    /// Poll the attached remote sync peer (`TroveUiApp::attach_remote_sync_library`) for its live
    /// CRDT watermark and promote causally dominated local commits to `RemoteConfirmed`, returning
    /// ONLY the newly confirmed commit IDs.
    pub async fn poll_remote_watermarks(&self) -> Result<Vec<String>, UiFfiError> {
        let (remote_node_id, remote_lib) = {
            let guard = self.coordinator.remote_sync.read().await;
            let peer = guard.as_ref().ok_or_else(|| UiFfiError::FailedPrecondition {
                message: "no remote sync peer attached; call attach_remote_sync_library first"
                    .into(),
            })?;
            (peer.node_id.clone(), peer.core_library.clone())
        };
        let before = self.session.current_view()?;
        let Some(intent) = query_remote_watermark_confirmation(
            &self.coordinator.core_library,
            &self.coordinator.node_id,
            &remote_lib,
            &remote_node_id,
            &before,
        )
        .await?
        else {
            return Ok(Vec::new());
        };
        self.apply_remote_confirmation_intent(&before, intent).await
    }

    /// Poll an explicit distinct remote `TroveLibrary`'s live CRDT watermark and promote causally
    /// dominated local commits to `RemoteConfirmed`, returning ONLY the newly confirmed commit IDs.
    pub async fn poll_remote_library_watermarks(
        &self,
        remote_node_id: String,
        remote_library: Arc<TroveLibrary>,
    ) -> Result<Vec<String>, UiFfiError> {
        if remote_library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let (remote_core, independent_client) = remote_library.core_library();
        let before = self.session.current_view()?;
        let query_res = query_remote_watermark_confirmation(
            &self.coordinator.core_library,
            &self.coordinator.node_id,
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
// TroveUiActivity (portable across native and wasm32)
// ============================================================================

fn is_activity_host_work(work: &ActivityWork) -> bool {
    !matches!(work, ActivityWork::CheckLocalFileVisibility { .. })
}

async fn check_local_files_visibility(
    library: &Library,
    file_ids: Vec<String>,
) -> BTreeMap<String, Vec<String>> {
    let mut visible_file_to_works: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for fid in file_ids {
        let hit = SearchHit {
            item_id: fid.clone(),
            kind: SearchKind::File,
            title: String::new(),
            field: SearchField::FileName,
            matched_as: SearchMatch::Exact,
            snippet: String::new(),
        };
        if let Ok(ResolvedSearchHit::File { work_bindings, .. }) = library
            .catalog()
            .resolve_search_hit_checked(&hit, &ItemQueryScope::All, None, None)
            .await
        {
            let work_ids = work_bindings.into_iter().map(|b| b.work_id).collect();
            visible_file_to_works.insert(fid, work_ids);
        }
    }
    visible_file_to_works
}

#[derive(Serialize)]
struct JsonActivitySnapshot<'a> {
    node_id: &'a str,
    workspace_id: &'a str,
    can_control_jobs: bool,
    jobs: &'a [JobRowState],
    #[serde(skip_serializing_if = "Option::is_none")]
    next_cursor: Option<&'a str>,
    has_more: bool,
    badge: &'a JobsBadge,
    active_observation_counts: &'a BTreeMap<String, usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    focused_run_command_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    view_this_batch: Option<&'a ViewThisBatchState>,
    loading: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<&'a UiError>,
    closed: bool,
    pending_work: Vec<PendingWorkDirective<&'a ActivityWork>>,
}

fn serialize_activity_snapshot(
    view: &ActivitySnapshot,
    pending_work: &BTreeMap<TaskId, ActivityWork>,
    can_control_jobs: bool,
) -> Result<String, serde_json::Error> {
    let directives: Vec<PendingWorkDirective<&ActivityWork>> = pending_work
        .iter()
        .map(|(task_id, work)| PendingWorkDirective {
            task_id: *task_id,
            work,
        })
        .collect();
    let json_view = JsonActivitySnapshot {
        node_id: &view.node_id,
        workspace_id: &view.workspace_id,
        can_control_jobs,
        jobs: &view.jobs,
        next_cursor: view.next_cursor.as_deref(),
        has_more: view.has_more,
        badge: &view.badge,
        active_observation_counts: &view.active_observation_counts,
        focused_run_command_id: view.focused_run_command_id.as_deref(),
        view_this_batch: view.view_this_batch.as_ref(),
        loading: view.loading,
        last_error: view.last_error.as_ref(),
        closed: view.closed,
        pending_work: directives,
    };
    serde_json::to_string(&json_view)
}

#[derive(uniffi::Object)]
pub struct TroveUiActivity {
    session: FactSession<ActivitySession>,
    can_control_jobs: Arc<AtomicBool>,
}

#[uniffi::export]
impl TroveUiActivity {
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
        let intent: ActivityIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        if let ActivityIntent::SetManagementCapabilities { can_control_jobs } = intent {
            self.can_control_jobs
                .store(can_control_jobs, Ordering::Release);
        }
        self.session.dispatch(intent).await
    }

    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_work_json()
    }

    pub async fn complete_work_json(
        &self,
        task_id: u64,
        reply_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let reply: ActivityReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive(task_id, reply).await
    }

    pub async fn pause_job(&self, run_command_id: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        self.session
            .dispatch(ActivityIntent::PauseJob { run_command_id })
            .await
    }

    pub async fn resume_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        self.session
            .dispatch(ActivityIntent::ResumeJob { run_command_id })
            .await
    }

    pub async fn cancel_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        self.session
            .dispatch(ActivityIntent::CancelJob { run_command_id })
            .await
    }

    pub async fn set_management_capabilities(
        &self,
        can_control_jobs: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.can_control_jobs
            .store(can_control_jobs, Ordering::Release);
        self.session
            .dispatch(ActivityIntent::SetManagementCapabilities { can_control_jobs })
            .await
    }

    /// Return the exact D06 `BatchViewOpenContext` JSON for the active `view_this_batch`, if any.
    pub fn view_this_batch_context_json(&self) -> Result<Option<String>, UiFfiError> {
        let view = self.session.current_view()?;
        match view.view_this_batch.as_ref() {
            Some(batch) => serde_json::to_string(&batch.open_context())
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
    }

    pub async fn close(&self) -> UiCloseReport {
        self.session
            .close_once(async {
                let _ = self.session.dispatch(ActivityIntent::Close).await;
                self.session.shutdown().await
            })
            .await
    }
}

impl ClosableSession for TroveUiActivity {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiActivity {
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

    /// Pause a running/pending job by `run_command_id` via `ManagementBackend::pause_job`.
    pub async fn pause_job(&self, run_command_id: String) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.pause_job(run_command_id).await
        }
        #[cfg(not(unix))]
        {
            let _ = run_command_id;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Resume a paused job by `run_command_id` via `ManagementBackend::resume_job` (C04/D05).
    pub async fn resume_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.resume_job(run_command_id).await
        }
        #[cfg(not(unix))]
        {
            let _ = run_command_id;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Cancel an active or paused job by `run_command_id` via `ManagementBackend::cancel_job`.
    pub async fn cancel_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.cancel_job(run_command_id).await
        }
        #[cfg(not(unix))]
        {
            let _ = run_command_id;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Enable or disable management job controls (`pause`/`resume`/`cancel`) based on route auth.
    pub async fn set_management_capabilities(
        &self,
        can_control_jobs: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner
                .set_management_capabilities(can_control_jobs)
                .await
        }
        #[cfg(not(unix))]
        {
            let _ = can_control_jobs;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Trigger manual Run Now for a subscription, forwarding `enqueue_if_busy` (`defer`) (C02).
    pub async fn run_subscription_now(
        &self,
        request_id: String,
        subscription_id: String,
        expected_revision: u64,
        enqueue_if_busy: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner
                .run_subscription_now(
                    request_id,
                    subscription_id,
                    expected_revision,
                    enqueue_if_busy,
                )
                .await
        }
        #[cfg(not(unix))]
        {
            let _ = (request_id, subscription_id, expected_revision, enqueue_if_busy);
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Withdraw a queued/deferred manual Run Now request (C02).
    pub async fn withdraw_pending_run_now(
        &self,
        subscription_id: String,
        request_id: String,
        expected_revision: u64,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner
                .withdraw_pending_run_now(subscription_id, request_id, expected_revision)
                .await
        }
        #[cfg(not(unix))]
        {
            let _ = (subscription_id, request_id, expected_revision);
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Stage local unsaved edits on a subscription row (`draft_dirty`/`draft_conflict` protection, F04).
    pub async fn edit_subscription_draft_json(
        &self,
        subscription_id: String,
        draft_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner
                .edit_subscription_draft_json(subscription_id, draft_json)
                .await
        }
        #[cfg(not(unix))]
        {
            let _ = (subscription_id, draft_json);
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Discard local unsaved draft edits and re-adopt the server revision for `subscription_id` (F04).
    pub async fn discard_subscription_draft(
        &self,
        subscription_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner
                .discard_subscription_draft(subscription_id)
                .await
        }
        #[cfg(not(unix))]
        {
            let _ = subscription_id;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    /// Return the exact D06 `BatchViewOpenContext` JSON (`work_ids`, `batch_member_ids`,
    /// `pending_sync_file_ids`) for the currently open `view_this_batch`, ready for
    /// `TroveUiApp::open_batch_view_json`.
    pub fn view_this_batch_context_json(&self) -> Result<Option<String>, UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.view_this_batch_context_json()
        }
        #[cfg(not(unix))]
        {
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
