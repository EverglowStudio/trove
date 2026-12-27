//! UniFFI-exported `trove-ui` session handles and live driver bindings.
//!
//! Exposes `trove-ui`'s real `rust-state` state machines and live `trove_core::library::Library` /
//! `trove_management` drivers across Swift (Mac Catalyst / iOS) and WASM hosts while keeping
//! business state, optimistic concurrency, cancellation, persistence, and close drains in Rust.

// Generated Node/Wasm hosts refer to the defining modules of exported records.
pub mod adjacent;
pub mod coordinator;
pub mod diagnostics;
pub mod envelope;
pub mod portable_management;
pub mod publisher;
pub use coordinator::TroveUiCoordinatorHandle;
pub use diagnostics::{UiDiagnostics, UiMetric};
pub use envelope::{UiDispatchDecision, UiHostTaskIdentity, UiSnapshotEnvelope};
pub use portable_management::{TroveUiPortableManagement, UiManagementTransportCallback};
// Generated Wasm hosts refer to the defining modules of exported records.
pub mod receipts;
pub mod registry;
pub mod rows;
pub use rows::{UiRowBatch, UiRowFrame, UiRowRun};
pub mod save_as;
pub use save_as::UiSaveAsCheckpoint;
pub mod schema;
mod session;
#[cfg(feature = "ui-smoke")]
mod smoke_action;
#[cfg(feature = "ui-smoke")]
mod smoke_fixture;
#[cfg(feature = "ui-smoke")]
mod smoke_recording;
pub mod storage;
pub use storage::{TroveUiCommandJournal, UiStoragePort};
mod workspace_store;
pub use adjacent::{AdjacentImageInput, ImageInputReceipt};

use futures::{StreamExt, future::join_all};
use rust_runtime::{
    BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm, TaskHandle,
};
use rust_state::{
    ClaimAuthority, ClaimError, Disposition, EventLog, Feature, HostWorkStatus, Input,
    MonotonicClock, PendingMeta, Store, TaskId, TaskRef, WorkClassification, drive_debounce,
};
use serde::{Deserialize, Serialize};
#[cfg(unix)]
use std::sync::atomic::AtomicU64;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, watch};
use trove_core::library::{
    ItemQueryScope, ItemReadVersion, ItemVersion, Library,
    catalog::search::{ResolvedSearchHit, SearchField, SearchHit, SearchKind, SearchMatch},
    views::{
        AppViewQuery, ViewAnchor, ViewLayout, ViewRecord, ViewSource, ViewSpec,
        presets::{AppBuiltinMountRefs, AppBuiltinViewPreset, app_builtin_views_with_refs},
    },
};
use trove_ui::{
    ActionCategory, ActionCenter, ActionCenterSnapshot, ActionIntent, ActionReply, ActionWork,
    ActivityIntent, ActivityReply, ActivitySession, ActivitySnapshot, ActivityWork,
    BatchViewOpenContext, BoundaryNotice, BuiltinViewAlias, Capabilities, CommandPersistenceStore,
    CommandReceipt, ConnectionIntent, ConnectionPhase, ConnectionReply, ConnectionSession,
    ConnectionSnapshot, ConnectionWork, DirectoryMountContext, EditorPermissions, InspectorIntent,
    InspectorReply, InspectorSession, InspectorSnapshot, InspectorWork, JournalCommandStatus,
    LayoutChrome, ListColumnPreferences, MediaItemKind, MediaOpenTarget, MediaPaneBinding,
    MediaSequenceSource, MediaSequenceWindow, MediaStageClosePhase, MediaStageError,
    MediaStageErrorKind, MediaStageFact, MediaStageIntent, MediaStageReply, MediaStageSession,
    MediaStageSnapshot, MediaStageWork, OrdinaryJournalEntry, OutputLease, PageRequestDirection,
    PaidSyncApplyReceiptState, PaidSyncPreviewState, PendingSaveAsCommand, PendingSaveAsKey,
    PlaybackIntent, PlaybackState, ProviderGroupState, ReconcileOutcome, Rect, ResourceBudget,
    RouteCatalogSnapshot, RouteChoiceValue, RouteOps, RouteOpsIntent, RouteOpsReply,
    RouteOpsSnapshot, RouteOpsWork, RoutePoolDisplay, SubscriptionOps, SubscriptionOpsIntent,
    SubscriptionOpsReply, SubscriptionOpsSnapshot, SubscriptionOpsWork, SyncCommitRecord,
    SyncCommitState, ThumbnailIntent, ThumbnailKey, ThumbnailReply, ThumbnailWindowSession,
    ThumbnailWindowSnapshot, ThumbnailWork, UiError, UiErrorCode, VIEW_PAGE_SIZE, ViewEditorIntent,
    ViewEditorPhase, ViewEditorReply, ViewEditorSession, ViewEditorSnapshot, ViewEditorWork,
    ViewIntent, ViewReference, ViewReply, ViewSession, ViewSnapshot, ViewWork, WorkspaceIntent,
    WorkspaceJournalStore, WorkspaceReply, WorkspaceSession, WorkspaceSnapshot, WorkspaceWork,
    build_batch_view_context, build_batch_works_view_spec, canonical_category_for_action_key,
    compute_layout_with_stacks,
    driver::{
        CANONICAL_BUILTIN_SIMILAR_SEED, CommitSettlementCheck, SyncWatermarkSnapshot,
        check_commit_settled, confirm_remote_watermark_snapshot,
        connection_intent_for_action_receipt, connection_intent_for_view_save,
        execute_action_work_with_store, execute_connection_work, execute_inspector_work,
        execute_view_editor_work, execute_view_work, fulfill_media_stage_boundary_request,
        list_persisted_views, prepare_view_row_action_intent, query_library_sync_watermark,
        query_remote_watermark_confirmation, read_consistent_view_record,
        resolve_media_sequence_for_source, resolve_view_reference,
    },
    is_uncertain_save_as_error,
    management_ops::{routes::RouteOpsExpected, subscriptions::SubscriptionOpsExpected},
    query_depends_on_rating, random_seed_fingerprint,
    sanitize_route_reply as ui_sanitize_route_reply,
    sanitize_subscription_reply as ui_sanitize_subscription_reply,
};
use weft_core::{ConnectError, ErrorCode, client::Client};

use crate::{
    MediaCommand, MediaError,
    library::{LibraryError, LibraryMediaOpenTarget, TroveLibrary, TroveLibraryMedia},
};
use receipts::{Directives, PendingWorkDirective};
pub use receipts::{UiTaskRef, UiWorkDisposition, UiWorkResult, UiWorkState};
use session::{ClosableSession, Delivery, UiSession};
#[cfg(test)]
use trove_ui::{JobRowState, JobsBadge, ViewThisBatchState};

type ActiveStageMedia = Arc<Mutex<Option<(u64, Arc<TroveLibraryMedia>)>>>;

/// Bounded wait for platform-owned media-stage close acknowledgements before surfacing timeout.
const MEDIA_STAGE_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// Bounded wait for in-flight Rust media reads to drain before proceeding with media close.
const MEDIA_READ_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
/// Bounded wait for host-owned activity watch stop acknowledgements (`StopWatchJobProgress`).
const ACTIVITY_CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
/// Bounded wait for host-owned subscriptions/routes task settlements during `close()`.
const MANAGEMENT_OPS_CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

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

    /// Redacted JSON parse error for sensitive/private management payloads:
    /// NEVER embeds raw Serde error messages that can echo secret strings or tokens.
    fn redacted_invalid_json(context: &str, error: &serde_json::Error) -> Self {
        Self::InvalidInput {
            message: format!(
                "invalid {context} JSON ({:?}) at line {}, column {}",
                error.classify(),
                error.line(),
                error.column()
            ),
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

/// Identity captured when the action was presented. Missing IDs and bindings
/// must match exactly. Versions and rating history belong to the live snapshot.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiRowActionTarget {
    pub row_id: String,
    pub item_id: Option<String>,
    pub work_id: Option<String>,
    pub binding_json: Option<String>,
}

impl UiRowActionTarget {
    fn check(&self, snapshot: &ViewSnapshot) -> Result<(), UiFfiError> {
        let row = snapshot.row_for_action(&self.row_id)?;
        let binding = self
            .binding_json
            .as_deref()
            .map(serde_json::from_str::<trove_ui::RowBinding>)
            .transpose()
            .map_err(UiFfiError::invalid_json)?;
        if self.item_id != row.item_id || self.work_id != row.work_id || binding != row.binding {
            return Err(UiFfiError::VersionChanged {
                message: "The row target changed. Choose the action again.".into(),
            });
        }
        Ok(())
    }
}

/// Typed business fact (or ordered host work directive) delivered via `facts()`.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiFactEvent {
    pub cursor: u64,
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

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncWatermarkWire {
    node_id: String,
    workspace_id: String,
    epoch: String,
    #[serde(with = "trove_ui::u64_decimal_serde")]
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
    Subscriptions,
    Routes,
    PortableManagement,
}

struct ChildEntry {
    tag: ChildTag,
    session: Weak<dyn ClosableSession>,
}

trait RetainedDrain: ClosableSession {
    fn is_terminal(&self) -> bool;
    fn acknowledge_cancelled_task(&self, domain: &str, task_id: u64) -> Result<bool, UiFfiError>;
    fn unsettled_claimed_summary(&self) -> Vec<(String, u64)>;
}

struct ClosingCoordinatorSession {
    coord: Arc<TroveUiCoordinatorHandle>,
    hook: registry::CoordinatorCloseHook<TroveUiCoordinatorHandle>,
}

impl ClosableSession for ClosingCoordinatorSession {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(async move {
            let _ = self.hook.register_closing();
            let report = self.coord.close().await;
            let _ = self.hook.mark_closed();
            report
        })
    }
}

#[derive(Default)]
struct RegistryState {
    closing: bool,
    pending_factories: usize,
    children: Vec<ChildEntry>,
    closing_orphans: Vec<Arc<dyn ClosableSession>>,
    retained_drains: Vec<Arc<dyn RetainedDrain>>,
    action_center: Option<Weak<TroveUiActionCenter>>,
    views: Vec<Weak<TroveUiView>>,
    view_editors: Vec<Weak<TroveUiViewEditor>>,
    connections: Vec<Weak<TroveUiConnection>>,
    activities: Vec<Weak<TroveUiActivity>>,
    subscriptions: Vec<Weak<TroveUiSubscriptions>>,
    routes: Vec<Weak<TroveUiRoutes>>,
    portable_managements: Vec<Weak<TroveUiPortableManagement>>,
}

struct ChildRegistry {
    state: Mutex<RegistryState>,
    coordinator_roots: Arc<registry::CoordinatorRootRegistry<TroveUiCoordinatorHandle>>,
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
            coordinator_roots: Arc::new(registry::CoordinatorRootRegistry::new()),
            factories_drained: Notify::new(),
        })
    }

    fn enter_factory(self: &Arc<Self>, library: &TroveLibrary) -> Result<FactoryGuard, UiFfiError> {
        let guard = self.enter_app_operation()?;
        if library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        Ok(guard)
    }

    fn enter_app_operation(self: &Arc<Self>) -> Result<FactoryGuard, UiFfiError> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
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
        // Retain non-terminal drains in ChildRegistry so unsettled claimed host tasks remain
        // acknowledgeable via `TroveUiApp::acknowledge_retained_management_cancellation` even
        // after an unclean close timeout (P0-1).
        state.retained_drains.retain(|d| !d.is_terminal());
        for drain in &state.retained_drains {
            let erased: Arc<dyn ClosableSession> = drain.clone();
            push_unique_session(&mut out, erased);
        }
        drop(state);
        for (hook, coord) in self
            .coordinator_roots
            .take_closing_or_active_hooks_for_shutdown()
        {
            let erased: Arc<dyn ClosableSession> = Arc::new(ClosingCoordinatorSession {
                coord,
                hook,
            });
            push_unique_session(&mut out, erased);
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
        if let Some(ac) = state.action_center.as_ref().and_then(|weak| weak.upgrade()) {
            let erased: Arc<dyn ClosableSession> = ac;
            push_unique_session(&mut out, erased);
        }
        drop(state);
        for (hook, coord) in self.coordinator_roots.all_active_hooks() {
            let erased: Arc<dyn ClosableSession> = Arc::new(ClosingCoordinatorSession {
                coord,
                hook,
            });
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

    fn try_register_connection(&self, conn: &Arc<TroveUiConnection>) -> Result<(), UiFfiError> {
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

    fn try_register_activity(&self, activity: &Arc<TroveUiActivity>) -> Result<(), UiFfiError> {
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

    fn try_register_subscriptions(
        &self,
        subscriptions: &Arc<TroveUiSubscriptions>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = subscriptions.clone();
        let drain: Arc<dyn RetainedDrain> = subscriptions.drain.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.subscriptions.retain(|w| w.strong_count() > 0);
        state.retained_drains.retain(|d| !d.is_terminal());
        state.children.push(ChildEntry {
            tag: ChildTag::Subscriptions,
            session: Arc::downgrade(&erased),
        });
        state.subscriptions.push(Arc::downgrade(subscriptions));
        state.retained_drains.push(drain);
        Ok(())
    }

    fn try_register_routes(&self, routes: &Arc<TroveUiRoutes>) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = routes.clone();
        let drain: Arc<dyn RetainedDrain> = routes.drain.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.routes.retain(|w| w.strong_count() > 0);
        state.retained_drains.retain(|d| !d.is_terminal());
        state.children.push(ChildEntry {
            tag: ChildTag::Routes,
            session: Arc::downgrade(&erased),
        });
        state.routes.push(Arc::downgrade(routes));
        state.retained_drains.push(drain);
        Ok(())
    }

    fn try_register_portable_management(
        &self,
        mgmt: &Arc<TroveUiPortableManagement>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = mgmt.clone();
        let drain: Arc<dyn RetainedDrain> = mgmt.drain.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.portable_managements.retain(|w| w.strong_count() > 0);
        state.retained_drains.retain(|d| !d.is_terminal());
        state.children.push(ChildEntry {
            tag: ChildTag::PortableManagement,
            session: Arc::downgrade(&erased),
        });
        state.portable_managements.push(Arc::downgrade(mgmt));
        state.retained_drains.push(drain);
        Ok(())
    }

    fn begin_open_coordinator(
        &self,
        workspace_key: &str,
    ) -> Result<registry::CoordinatorOpenGuard<TroveUiCoordinatorHandle>, UiFfiError> {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            return Err(UiFfiError::Closed);
        }
        self.coordinator_roots.begin_open(workspace_key)
    }

    fn activate_coordinator(
        &self,
        guard: registry::CoordinatorOpenGuard<TroveUiCoordinatorHandle>,
        coord: &Arc<TroveUiCoordinatorHandle>,
    ) -> Result<
        registry::CoordinatorCloseHook<TroveUiCoordinatorHandle>,
        (
            registry::CoordinatorOpenGuard<TroveUiCoordinatorHandle>,
            UiFfiError,
        ),
    > {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            return Err((guard, UiFfiError::Closed));
        }
        guard.activate(coord)
    }

    fn live_coordinators(&self) -> Vec<Arc<TroveUiCoordinatorHandle>> {
        self.coordinator_roots
            .all_active_hooks()
            .into_iter()
            .map(|(_, coord)| coord)
            .collect()
    }

    fn register_coordinator_closing(
        &self,
        workspace_key: &str,
        instance_id: &str,
    ) -> Result<(), UiFfiError> {
        self.coordinator_roots
            .register_closing(workspace_key, instance_id)
    }

    fn mark_coordinator_closed(
        &self,
        workspace_key: &str,
        instance_id: &str,
    ) -> Result<(), UiFfiError> {
        self.coordinator_roots
            .mark_closed(workspace_key, instance_id)
    }

    fn coordinator_root_phase(&self, workspace_key: &str) -> registry::CoordinatorRootPhase {
        self.coordinator_roots.phase(workspace_key)
    }

    fn active_coordinator_hook(
        &self,
        workspace_key: &str,
    ) -> Option<(
        registry::CoordinatorCloseHook<TroveUiCoordinatorHandle>,
        Arc<TroveUiCoordinatorHandle>,
    )> {
        self.coordinator_roots.active_hook(workspace_key)
    }

    fn unsettled_retained_tasks(&self) -> Vec<(String, u64)> {
        let drains: Vec<Arc<dyn RetainedDrain>> = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            state.retained_drains.retain(|d| !d.is_terminal());
            state.retained_drains.clone()
        };
        let mut out = Vec::new();
        for drain in drains {
            out.extend(drain.unsettled_claimed_summary());
        }
        out
    }

    fn acknowledge_retained_task(&self, domain: &str, task_id: u64) -> Result<bool, UiFfiError> {
        let drains: Vec<Arc<dyn RetainedDrain>> = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            state.retained_drains.retain(|d| !d.is_terminal());
            state.retained_drains.clone()
        };
        for drain in drains {
            if drain.acknowledge_cancelled_task(domain, task_id)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn register_view_editor_async(
        &self,
        editor: &Arc<TroveUiViewEditor>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = editor.clone();
        let rejected = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            if state.closing {
                true
            } else {
                state
                    .children
                    .retain(|entry| entry.session.strong_count() > 0);
                state.view_editors.retain(|w| w.strong_count() > 0);
                state.children.push(ChildEntry {
                    tag: ChildTag::ViewEditor,
                    session: Arc::downgrade(&erased),
                });
                state.view_editors.push(Arc::downgrade(editor));
                false
            }
        };
        if rejected {
            let _ = erased.close_erased().await;
            return Err(UiFfiError::Closed);
        }
        Ok(())
    }

    fn live_views(&self) -> Vec<Arc<TroveUiView>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.views.retain(|w| w.strong_count() > 0);
        state.views.iter().filter_map(Weak::upgrade).collect()
    }

    fn live_view_editors(&self) -> Vec<Arc<TroveUiViewEditor>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.view_editors.retain(|w| w.strong_count() > 0);
        state
            .view_editors
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }

    fn live_connections(&self) -> Vec<Arc<TroveUiConnection>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.connections.retain(|w| w.strong_count() > 0);
        state.connections.iter().filter_map(Weak::upgrade).collect()
    }

    fn live_activities(&self) -> Vec<Arc<TroveUiActivity>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .activities
            .retain(|w| w.upgrade().is_some_and(|a| !a.is_closed()));
        state
            .activities
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|a| !a.is_closed())
            .collect()
    }

    fn live_subscriptions(&self) -> Vec<Arc<TroveUiSubscriptions>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .subscriptions
            .retain(|w| w.upgrade().is_some_and(|s| !s.is_closed()));
        state
            .subscriptions
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|s| !s.is_closed())
            .collect()
    }

    fn live_routes(&self) -> Vec<Arc<TroveUiRoutes>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .routes
            .retain(|w| w.upgrade().is_some_and(|r| !r.is_closed()));
        state
            .routes
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|r| !r.is_closed())
            .collect()
    }

    fn live_portable_managements(&self) -> Vec<Arc<TroveUiPortableManagement>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .portable_managements
            .retain(|w| w.upgrade().is_some_and(|m| !m.is_closed()));
        state
            .portable_managements
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|m| !m.is_closed())
            .collect()
    }

    fn live_action_center(&self) -> Option<Arc<TroveUiActionCenter>> {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.action_center.as_ref().and_then(Weak::upgrade)
    }
}

#[cfg(unix)]
#[derive(Clone)]
struct LiveManagementRecord {
    is_remote: bool,
    node_id: String,
    handle: Weak<TroveUiPortableManagement>,
}

struct RemoteSyncPeer {
    node_id: String,
    library: Arc<TroveLibrary>,
    core_library: Arc<Library>,
    client: Option<Client>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ManagementScope {
    Local,
    Remote,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AuthorizedManagementTarget {
    node_id: String,
    scope: ManagementScope,
}

struct AppTargetState {
    library_has_local_mgmt_sock: bool,
    explicit_local_mgmt: Option<bool>,
    explicit_remote_mgmt: Option<bool>,
    explicit_mgmt_node_id: Option<String>,
    management_authority_epoch: u64,
    #[cfg(unix)]
    live_managements: BTreeMap<u64, LiveManagementRecord>,
    #[cfg(unix)]
    live_imports: Weak<crate::online::nas::NasImportSession>,
    remote_sync: Option<RemoteSyncPeer>,
    read_only_ceiling: bool,
    can_write_views: bool,
}

impl AppTargetState {
    fn bump_management_authority_epoch(&mut self) {
        self.management_authority_epoch = self.management_authority_epoch.saturating_add(1);
    }

    fn configured_management_targets(&self, app_node_id: &str) -> Vec<AuthorizedManagementTarget> {
        let (local_mgmt, remote_mgmt, _) = self.effective_management(app_node_id);
        if !local_mgmt && !remote_mgmt {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut push_unique = |node_id: String, scope: ManagementScope| {
            if !node_id.trim().is_empty()
                && !out
                    .iter()
                    .any(|t: &AuthorizedManagementTarget| t.node_id == node_id && t.scope == scope)
            {
                out.push(AuthorizedManagementTarget { node_id, scope });
            }
        };

        if let Some(explicit) = self
            .explicit_mgmt_node_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let scope = match (local_mgmt, remote_mgmt) {
                (true, false) => ManagementScope::Local,
                (false, true) => ManagementScope::Remote,
                (true, true) => {
                    if explicit == app_node_id {
                        ManagementScope::Local
                    } else {
                        ManagementScope::Remote
                    }
                }
                (false, false) => return Vec::new(),
            };
            push_unique(explicit.to_owned(), scope);
            return out;
        }

        if local_mgmt {
            push_unique(app_node_id.to_owned(), ManagementScope::Local);
            #[cfg(unix)]
            for record in self.live_managements.values().filter(|r| !r.is_remote) {
                push_unique(record.node_id.clone(), ManagementScope::Local);
            }
        }
        if remote_mgmt {
            #[cfg(unix)]
            for record in self.live_managements.values().filter(|r| r.is_remote) {
                push_unique(record.node_id.clone(), ManagementScope::Remote);
            }
        }
        out
    }

    fn authorized_management_targets(&self, app_node_id: &str) -> Vec<AuthorizedManagementTarget> {
        if self.read_only_ceiling {
            return Vec::new();
        }
        self.configured_management_targets(app_node_id)
    }

    fn authorize_target(
        &self,
        app_node_id: &str,
        target_node_id: &str,
    ) -> Option<(ManagementScope, u64)> {
        let trimmed = target_node_id.trim();
        if trimmed.is_empty() {
            return None;
        }
        let targets = self.authorized_management_targets(app_node_id);
        targets
            .into_iter()
            .find(|target| target.node_id == trimmed)
            .map(|target| (target.scope, self.management_authority_epoch))
    }
    fn effective_management(&self, app_node_id: &str) -> (bool, bool, Option<String>) {
        #[cfg(unix)]
        let (has_live_local, has_live_remote, latest_live_node) = (
            self.live_managements.values().any(|r| !r.is_remote),
            self.live_managements.values().any(|r| r.is_remote),
            self.live_managements
                .iter()
                .next_back()
                .map(|(_, r)| r.node_id.clone()),
        );
        #[cfg(not(unix))]
        let (has_live_local, has_live_remote, latest_live_node): (
            bool,
            bool,
            Option<String>,
        ) = (false, false, None);

        let local_mgmt = match self.explicit_local_mgmt {
            Some(explicit) => explicit,
            None => has_live_local || self.library_has_local_mgmt_sock,
        };
        let remote_mgmt = match self.explicit_remote_mgmt {
            Some(explicit) => explicit,
            None => has_live_remote,
        };
        let mgmt_node_id = if !local_mgmt && !remote_mgmt {
            None
        } else {
            let live_node = latest_live_node
                .filter(|_| (has_live_remote && remote_mgmt) || (has_live_local && local_mgmt));
            live_node
                .or_else(|| self.explicit_mgmt_node_id.clone())
                .or_else(|| local_mgmt.then(|| app_node_id.to_owned()))
        };
        (local_mgmt, remote_mgmt, mgmt_node_id)
    }

    fn capabilities(&self, app_node_id: &str, library_is_remote: bool) -> Capabilities {
        let (local_management, remote_management, _) = self.effective_management(app_node_id);
        Capabilities {
            local_library: true,
            local_management: local_management && !self.read_only_ceiling,
            remote_media: library_is_remote || self.remote_sync.is_some(),
            remote_management: remote_management && !self.read_only_ceiling,
            search_ready: false,
        }
    }

    fn target_status_json(
        &self,
        app_node_id: &str,
        workspace_id: &str,
        library_is_remote: bool,
    ) -> Result<String, UiFfiError> {
        let (local_management, remote_management, management_node_id) =
            self.effective_management(app_node_id);
        let remote_sync_configured = self.remote_sync.is_some();
        let remote_sync_node_id = self.remote_sync.as_ref().map(|p| p.node_id.clone());
        let capabilities = Capabilities {
            local_library: true,
            local_management,
            remote_media: library_is_remote || remote_sync_configured,
            remote_management,
            search_ready: false,
        };
        let wire = TargetStatusWire {
            library_node_id: app_node_id.to_owned(),
            workspace_id: workspace_id.to_owned(),
            library_is_remote,
            remote_sync_configured,
            remote_sync_node_id,
            management_node_id,
            capabilities,
            read_only_ceiling: self.read_only_ceiling,
            can_write_views: self.can_write_views,
        };
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }
}

#[derive(Clone, Debug)]
struct TrackedCommitEntry {
    local_version: ItemVersion,
    remote_sync_configured: bool,
    confirmed_watermark: Option<String>,
}

fn push_len_prefixed(buf: &mut String, part: &str) {
    buf.push_str(&part.len().to_string());
    buf.push(':');
    buf.push_str(part);
    buf.push(';');
}

fn compute_library_identity(identity: &crate::library::runtime::LibraryBackingIdentity) -> String {
    use crate::library::runtime::LibraryBackingIdentity;

    let mut canonical = String::new();
    match identity {
        #[cfg(unix)]
        LibraryBackingIdentity::NativeLocal {
            owner_identity,
            root,
            workspace,
        } => {
            push_len_prefixed(&mut canonical, "native-local");
            push_len_prefixed(&mut canonical, owner_identity);
            push_len_prefixed(&mut canonical, &root.to_string_lossy());
            push_len_prefixed(&mut canonical, workspace);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::NativePair {
            owner_identity,
            root,
            workspace,
            pairing_id,
            base_url,
        } => {
            push_len_prefixed(&mut canonical, "native-pair");
            push_len_prefixed(&mut canonical, owner_identity);
            push_len_prefixed(&mut canonical, &root.to_string_lossy());
            push_len_prefixed(&mut canonical, workspace);
            push_len_prefixed(&mut canonical, pairing_id);
            push_len_prefixed(&mut canonical, base_url);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::DaemonLocal {
            platform_sock,
            workspace,
        } => {
            push_len_prefixed(&mut canonical, "daemon-local");
            push_len_prefixed(&mut canonical, &platform_sock.to_string_lossy());
            push_len_prefixed(&mut canonical, workspace);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::DaemonPair {
            management_sock,
            workspace,
            pairing_id,
            base_url,
        } => {
            push_len_prefixed(&mut canonical, "daemon-pair");
            push_len_prefixed(&mut canonical, &management_sock.to_string_lossy());
            push_len_prefixed(&mut canonical, workspace);
            push_len_prefixed(&mut canonical, pairing_id);
            push_len_prefixed(&mut canonical, base_url);
        }
        LibraryBackingIdentity::WebPeer { origin, workspace } => {
            push_len_prefixed(&mut canonical, "web-peer");
            push_len_prefixed(&mut canonical, origin);
            push_len_prefixed(&mut canonical, workspace);
        }
        #[cfg(target_arch = "wasm32")]
        LibraryBackingIdentity::WebOpfs {
            owner_identity,
            workspace,
        } => {
            push_len_prefixed(&mut canonical, "web-opfs");
            push_len_prefixed(&mut canonical, owner_identity);
            push_len_prefixed(&mut canonical, workspace);
        }
    }
    format!(
        "lib:v1:{}{}{}{}",
        random_seed_fingerprint(&format!("p0:{canonical}")),
        random_seed_fingerprint(&format!("p1:{canonical}")),
        random_seed_fingerprint(&format!("p2:{canonical}")),
        random_seed_fingerprint(&format!("p3:{canonical}")),
    )
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SaveAsLedgerRecord {
    key: PendingSaveAsKey,
    command: PendingSaveAsCommand,
    #[serde(default)]
    seq: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExportedSaveAsLedgerWire {
    version: u32,
    #[serde(default)]
    revision: u64,
    library_identity: String,
    workspace_id: String,
    entries: Vec<SaveAsLedgerRecord>,
}

#[derive(Default)]
struct SaveAsLedgerState {
    entries: BTreeMap<String, SaveAsLedgerRecord>,
    in_flight: BTreeSet<String>,
    started: bool,
    next_seq: u64,
    revision: u64,
    confirmed_revision: u64,
}

/// Atomic, `command_id`-keyed Save-As ledger scoped to a single library identity.
///
/// Multiple concurrent editors on the same `(workspace_id, source_item_id)` never overwrite or
/// wipe each other's distinct unresolved `command_id`s, and late `close()` / `Drop` calls can
/// never resurrect an already-settled `command_id`.
#[derive(Clone, Default)]
struct SaveAsLedgerStore {
    inner: Arc<Mutex<SaveAsLedgerState>>,
}

impl SaveAsLedgerStore {
    fn new() -> Self {
        Self::default()
    }

    fn is_settled(&self, command_id: &str) -> bool {
        !self.inner.lock().unwrap().entries.contains_key(command_id)
    }

    fn get_for_key(&self, key: &PendingSaveAsKey) -> Option<PendingSaveAsCommand> {
        let state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
        state
            .entries
            .values()
            .filter(|rec| rec.key == *key)
            .min_by_key(|rec| rec.seq)
            .map(|rec| rec.command.clone())
    }

    fn record_in_flight(
        &self,
        key: PendingSaveAsKey,
        command: PendingSaveAsCommand,
    ) -> Result<(), UiError> {
        if command.command_id.trim().is_empty() {
            return Err(UiError::new(
                UiErrorCode::InvalidArgument,
                "empty command id",
            ));
        }
        let mut state = self.inner.lock().unwrap();
        state.started = true;
        if state.in_flight.contains(&command.command_id) {
            return Err(UiError::new(
                UiErrorCode::Unavailable,
                "command already in flight",
            ));
        }
        if let Some(existing) = state.entries.get(&command.command_id)
            && (existing.key != key
                || existing.command.source_item_id != command.source_item_id
                || existing.command.new_name != command.new_name
                || existing.command.spec != command.spec)
        {
            return Err(UiError::new(
                UiErrorCode::Conflict,
                "command id already refers to a different view",
            ));
        }
        state.in_flight.insert(command.command_id.clone());
        if let Some(existing) = state.entries.get_mut(&command.command_id) {
            existing.command = command;
        } else {
            state.next_seq = state.next_seq.saturating_add(1);
            let seq = state.next_seq;
            state.entries.insert(
                command.command_id.clone(),
                SaveAsLedgerRecord { key, command, seq },
            );
        }
        state.revision = state.revision.saturating_add(1);
        Ok(())
    }

    fn release(&self, command_id: &str) {
        self.inner.lock().unwrap().in_flight.remove(command_id);
    }

    fn mark_uncertain(&self, command_id: &str, reason: String) {
        let mut state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(existing) = state.entries.get_mut(command_id) {
            existing.command.awaiting_reconcile = true;
            existing.command.reason = Some(reason);
            state.revision = state.revision.saturating_add(1);
        }
    }

    fn save_as_failed(&self, command_id: &str, mut error: UiError) -> UiError {
        // A dead watch says nothing about a previous attempt. Keep the editor's
        // pending command in sync with the shared ledger across retry and close.
        if matches!(
            error.code,
            UiErrorCode::Closed | UiErrorCode::ResourceExhausted
        ) {
            error.code = UiErrorCode::Unavailable;
            error.retryable = true;
        }
        if is_uncertain_save_as_error(&error) {
            self.mark_uncertain(command_id, error.message.clone());
        } else {
            self.settle_command_id(command_id);
        }
        error
    }

    fn settle_command_id(&self, command_id: &str) {
        let mut state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
        if state.entries.remove(command_id).is_some() {
            state.revision = state.revision.saturating_add(1);
        }
    }

    // A detached editor may only update an entry that is still owned by
    // this ledger. No tombstone or late recreation of a settled record.
    fn retain_on_close(&self, key: PendingSaveAsKey, command: PendingSaveAsCommand) {
        let mut state = self.inner.lock().unwrap();
        if let Some(existing) = state.entries.get_mut(&command.command_id)
            && existing.key == key
            && existing.command.spec == command.spec
        {
            existing.command.awaiting_reconcile = true;
            if existing.command.reason.is_none() {
                existing.command.reason = command.reason;
            }
            state.revision = state.revision.saturating_add(1);
        }
    }

    fn verify_checkpoint(
        &self,
        library_identity: &str,
        workspace_id: &str,
        key: &PendingSaveAsKey,
        command: &PendingSaveAsCommand,
        wire: &ExportedSaveAsLedgerWire,
    ) -> Result<(), UiFfiError> {
        let mut state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
        let mut matches = wire
            .entries
            .iter()
            .filter(|r| r.command.command_id == command.command_id);
        if wire.version != 1
            || wire.library_identity != library_identity
            || wire.workspace_id != workspace_id
            || !matches
                .next()
                .is_some_and(|r| r.key == *key && r.command == *command)
            || matches.next().is_some()
        {
            return Err(UiFfiError::invalid_input(
                "save-as checkpoint does not match the prepared command",
            ));
        }
        let mut current: Vec<SaveAsLedgerRecord> = state.entries.values().cloned().collect();
        current.sort_by_key(|rec| rec.seq);
        if wire.revision != state.revision
            || wire.revision < state.confirmed_revision
            || wire.entries != current
        {
            return Err(UiFfiError::invalid_input(
                "save-as checkpoint is stale and does not match the current pending ledger",
            ));
        }
        state.confirmed_revision = wire.revision;
        Ok(())
    }

    fn export_json(
        &self,
        library_identity: &str,
        workspace_id: &str,
    ) -> Result<String, UiFfiError> {
        let (revision, mut entries): (u64, Vec<SaveAsLedgerRecord>) = {
            let state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
            (state.revision, state.entries.values().cloned().collect())
        };
        entries.sort_by_key(|rec| rec.seq);
        serde_json::to_string(&ExportedSaveAsLedgerWire {
            version: 1,
            revision,
            library_identity: library_identity.to_owned(),
            workspace_id: workspace_id.to_owned(),
            entries,
        })
        .map_err(UiFfiError::serialization)
    }

    fn restore_json(
        &self,
        expected_library_identity: &str,
        expected_workspace_id: &str,
        ledger_json: &str,
    ) -> Result<(), UiFfiError> {
        let wire: ExportedSaveAsLedgerWire =
            serde_json::from_str(ledger_json).map_err(UiFfiError::invalid_json)?;
        if wire.version != 1 {
            return Err(UiFfiError::invalid_input(format!(
                "unsupported pending save-as ledger version {}",
                wire.version
            )));
        }
        if wire.library_identity != expected_library_identity
            || wire.workspace_id != expected_workspace_id
        {
            return Err(UiFfiError::PermissionDenied {
                message: "pending save-as ledger belongs to a different library or workspace"
                    .into(),
            });
        }
        let mut seen = BTreeSet::new();
        for entry in &wire.entries {
            if !seen.insert(&entry.command.command_id) {
                return Err(UiFfiError::invalid_input("duplicate save-as command"));
            }
            if entry.key.workspace_id != expected_workspace_id {
                return Err(UiFfiError::PermissionDenied {
                    message: "pending save-as ledger entry workspace mismatch".into(),
                });
            }
            if entry.command.command_id.trim().is_empty() {
                return Err(UiFfiError::invalid_input(
                    "pending save-as ledger entry has empty command_id",
                ));
            }
            let source_matches = match (&entry.command.source_item_id, &entry.key.source_item_id) {
                (Some(cmd_src), Some(key_src)) => cmd_src == key_src,
                (None, None) => true,
                (None, Some(key_src)) => key_src.starts_with("builtin:"),
                (Some(_), None) => false,
            };
            if !source_matches {
                return Err(UiFfiError::invalid_input(
                    "pending save-as ledger entry source_item_id does not match key",
                ));
            }
        }
        let mut state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
        if state.started {
            return Err(UiFfiError::invalid_input(
                "restore the ledger once before issuing commands",
            ));
        }
        state.started = true;
        for mut entry in wire.entries {
            state.next_seq = state.next_seq.saturating_add(1);
            entry.seq = state.next_seq;
            entry.command.awaiting_reconcile = true;
            state
                .entries
                .insert(entry.command.command_id.clone(), entry);
        }
        state.revision = wire.revision;
        state.confirmed_revision = wire.revision;
        Ok(())
    }
}

/// Cross-session coordinator shared weakly/downward by `TroveUiApp` and session drivers
/// without forming `Arc` cycles back to `TroveUiApp`.
pub(crate) struct AppCoordinator {
    node_id: String,
    workspace_id: String,
    library_identity: String,
    library_is_remote: bool,
    library: Arc<TroveLibrary>,
    core_library: Arc<Library>,
    registry: Arc<ChildRegistry>,
    target_state: Mutex<AppTargetState>,
    tracked_commits: Arc<Mutex<BTreeMap<String, TrackedCommitEntry>>>,
    save_as_ledger: SaveAsLedgerStore,
    #[cfg(unix)]
    next_mgmt_handle_id: AtomicU64,
}

impl AppCoordinator {
    #[cfg(unix)]
    pub(crate) fn register_imports(
        &self,
        session: &Arc<crate::online::nas::NasImportSession>,
    ) -> Result<(), LibraryError> {
        let mut state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if state.read_only_ceiling
            || !state.can_write_views
            || state.explicit_local_mgmt == Some(false)
            || state.explicit_remote_mgmt != Some(true)
        {
            return Err(LibraryError::PermissionDenied);
        }
        if state.live_imports.upgrade().is_some_and(|s| !s.is_closed()) {
            return Err(LibraryError::Busy);
        }
        state.live_imports = Arc::downgrade(session);
        Ok(())
    }

    // Resolving a built-in view can run predicate normalization and the
    // complete local SQL query on the caller's first poll.
    async fn resolve_view_for_host(
        &self,
        view_id: &str,
    ) -> Result<trove_ui::driver::ResolvedViewReference, UiFfiError> {
        let library = self.core_library.clone();
        let view_id = view_id.to_owned();
        let guard = self.registry.enter_factory(&self.library)?;
        let task = rust_runtime::spawn(async move {
            let _guard = guard;
            Box::pin(resolve_view_reference(&library, &view_id)).await
        });
        let _cancel = task.cancellation_token().drop_guard();
        task.wait()
            .await
            .map_err(|_| UiFfiError::Internal {
                message: "view resolution task stopped".into(),
            })?
            .map_err(UiFfiError::from)
    }

    async fn verify_library_pairing_ffi(&self) -> Result<(), UiFfiError> {
        self.library
            .verify_pairing_live()
            .await
            .map_err(UiFfiError::from)
    }

    async fn verify_library_pairing_ui(&self) -> Result<(), UiError> {
        self.library.verify_pairing_live_ui().await
    }

    #[cfg(unix)]
    fn next_management_handle_id(&self) -> u64 {
        self.next_mgmt_handle_id.fetch_add(1, Ordering::Relaxed)
    }

    fn capabilities(&self) -> Capabilities {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.capabilities(&self.node_id, self.library_is_remote)
    }

    fn editor_permissions(&self, can_publish_mounts: bool) -> EditorPermissions {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let caps = state.capabilities(&self.node_id, self.library_is_remote);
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
            .unwrap_or_else(|err| err.into_inner());
        state.target_status_json(&self.node_id, &self.workspace_id, self.library_is_remote)
    }

    fn is_remote_sync_configured(&self) -> bool {
        self.target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remote_sync
            .is_some()
    }

    fn read_only_ceiling(&self) -> bool {
        self.target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .read_only_ceiling
    }

    fn authorize_target(&self, target_node_id: &str) -> Option<(ManagementScope, u64)> {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.authorize_target(&self.node_id, target_node_id)
    }

    fn target_retargeted_away_from(&self, bound_node_id: &str) -> bool {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let targets = state.configured_management_targets(&self.node_id);
        !targets.is_empty() && !targets.iter().any(|t| t.node_id == bound_node_id)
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
        let mut map = self
            .tracked_commits
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let preserved_wm = map
            .get(&commit_id)
            .filter(|existing| existing.local_version == local_version)
            .and_then(|existing| existing.confirmed_watermark.clone());
        map.insert(
            commit_id,
            TrackedCommitEntry {
                local_version,
                remote_sync_configured,
                confirmed_watermark: preserved_wm,
            },
        );
    }

    async fn record_confirmed_commits(
        &self,
        source_conn_ptr: Option<usize>,
        commit_ids: &[String],
        watermark: &str,
    ) {
        if commit_ids.is_empty() || watermark.trim().is_empty() {
            return;
        }
        {
            let mut map = self
                .tracked_commits
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            for cid in commit_ids {
                if let Some(entry) = map.get_mut(cid) {
                    entry.confirmed_watermark = Some(watermark.to_owned());
                }
            }
        }
        let intent = ConnectionIntent::ConfirmRemoteWatermark {
            commit_ids: commit_ids.to_vec(),
            watermark: watermark.to_owned(),
        };
        for conn in self.registry.live_connections() {
            if source_conn_ptr == Some(Arc::as_ptr(&conn) as usize) {
                continue;
            }
            let _ = conn.session.dispatch(intent.clone()).await;
        }
    }

    fn tracked_sync_records(&self) -> BTreeMap<String, SyncCommitRecord> {
        self.tracked_commits
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .iter()
            .map(|(cid, entry)| {
                let state = if let Some(ref wm) = entry.confirmed_watermark {
                    SyncCommitState::RemoteConfirmed {
                        local_version: entry.local_version.clone(),
                        confirmed_watermark: wm.clone(),
                    }
                } else if entry.remote_sync_configured {
                    SyncCommitState::PendingSync {
                        local_version: entry.local_version.clone(),
                    }
                } else {
                    SyncCommitState::LocalSaved {
                        local_version: entry.local_version.clone(),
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

    async fn broadcast_editor_permissions(&self) {
        for editor in self.registry.live_view_editors() {
            editor.sync_live_permissions().await;
        }
    }

    async fn broadcast_capabilities(&self) {
        let capabilities = self.capabilities();
        self.broadcast_connection_intent(ConnectionIntent::UpdateCapabilities { capabilities })
            .await;
    }

    async fn broadcast_management_ops_capabilities(&self) {
        for subscriptions in self.registry.live_subscriptions() {
            subscriptions.sync_live_capabilities().await;
        }
        for routes in self.registry.live_routes() {
            routes.sync_live_capabilities().await;
        }
        for mgmt in self.registry.live_portable_managements() {
            mgmt.sync_live_capabilities().await;
        }
    }

    async fn broadcast_capabilities_and_editors(&self) {
        let capabilities = self.capabilities();
        self.broadcast_connection_intent(ConnectionIntent::UpdateCapabilities { capabilities })
            .await;
        for activity in self.registry.live_activities() {
            activity.sync_live_capabilities().await;
        }
        for coord in self.registry.live_coordinators() {
            coord.sync_live_permissions().await;
        }
        self.broadcast_management_ops_capabilities().await;
        self.broadcast_editor_permissions().await;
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
        // Authoritatively propagate Work rating & Undo changes together with confirmed `ItemVersion`
        // across all open TroveUiView instances so each view refilters/resorts according to its own
        // predicate & order and preserves authoritative `(current_rating100, work_version)` for OCC.
        if let Some(work_id) = rating_work_id
            && (receipt.new_rating100.is_some() || receipt.rating_cleared)
        {
            let views = self.registry.live_views();
            for view in views {
                let _ = view
                    .session
                    .dispatch(ViewIntent::TargetedWorkInvalidatedVersioned {
                        work_id: work_id.clone(),
                        new_rating100: receipt.new_rating100,
                        new_version: receipt.confirmed_version.clone(),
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
        self.on_view_save(command_id, new_version.clone()).await;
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
                    .dispatch(ViewIntent::DefinitionVersionedRefreshed {
                        view_id: effective_view_id.to_owned(),
                        spec: Box::new(updated_spec.clone()),
                        rerandomized_scope: Some(rerandomized_scope.clone()),
                        definition_version: Some(new_version.clone()),
                    })
                    .await;
            }
        }
    }

    async fn close_remote_sync(&self) {
        let client = {
            let mut state = self
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.remote_sync.take().and_then(|peer| peer.client)
        };
        if let Some(client) = client {
            client.close().await;
        }
    }
}

fn push_unique_session(
    out: &mut Vec<Arc<dyn ClosableSession>>,
    candidate: Arc<dyn ClosableSession>,
) {
    let ptr = Arc::as_ptr(&candidate) as *const ();
    if !out
        .iter()
        .any(|existing| (Arc::as_ptr(existing) as *const ()) == ptr)
    {
        out.push(candidate);
    }
}

/// Unified workspace command persistence adapter bridging `TroveUiApp`'s live
/// [`DualClassCommandJournal`] (including attached foreign [`UiStoragePort`]s) directly into
/// both `TroveUiActionCenter` and `TroveUiCoordinatorHandle` (P0-8 & P0-9).
struct AppJournalCommandStore {
    journal: Arc<Mutex<trove_ui::DualClassCommandJournal>>,
    workspace_id: String,
    store: Mutex<WorkspaceJournalStore>,
}

impl AppJournalCommandStore {
    fn new(journal: Arc<Mutex<trove_ui::DualClassCommandJournal>>, workspace_id: String) -> Self {
        let initial_store = journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .workspace_command_store(&workspace_id);
        Self {
            journal,
            workspace_id,
            store: Mutex::new(initial_store),
        }
    }

    fn replace_journal(&self, next: trove_ui::DualClassCommandJournal) {
        let next_store = next.workspace_command_store(&self.workspace_id);
        *self.journal.lock().unwrap_or_else(|e| e.into_inner()) = next;
        *self.store.lock().unwrap_or_else(|e| e.into_inner()) = next_store;
    }

    fn current_journal(&self) -> trove_ui::DualClassCommandJournal {
        self.journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    async fn checkpoint_ordinary_pending(
        &self,
        entry: OrdinaryJournalEntry,
    ) -> Result<(), UiError> {
        let journal = self.current_journal();
        journal.record_ordinary_pending(entry).await
    }

    async fn remove_ordinary_command(&self, command_id: &str) -> Result<usize, UiError> {
        let journal = self.current_journal();
        journal
            .remove_ordinary_commands(&self.workspace_id, &[command_id.to_owned()])
            .await
    }
}

impl CommandPersistenceStore for AppJournalCommandStore {
    fn load_unresolved(
        &self,
    ) -> rust_runtime::BoxFuture<'_, Result<Vec<trove_ui::PersistedPendingCommand>, UiError>> {
        let store = self.store.lock().unwrap_or_else(|e| e.into_inner()).clone();
        Box::pin(async move { store.load_unresolved().await })
    }

    fn save_unresolved<'a>(
        &'a self,
        commands: &'a [trove_ui::PersistedPendingCommand],
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>> {
        let store = self.store.lock().unwrap_or_else(|e| e.into_inner()).clone();
        Box::pin(async move { store.save_unresolved(commands).await })
    }
}

/// Shared fail-closed permission guard for both `TroveUiActionCenter` and
/// `TroveUiCoordinatorHandle` action dispatch (P0-3).
fn enforce_action_intent_permissions(
    intent: &mut ActionIntent,
    coordinator: &AppCoordinator,
) -> Result<(), UiFfiError> {
    match intent {
        ActionIntent::SetReadOnlyCeiling { read_only } => {
            *read_only = *read_only || coordinator.read_only_ceiling();
        }
        ActionIntent::RateWork { .. } | ActionIntent::DispatchUndo { .. }
            if coordinator.read_only_ceiling() =>
        {
            return Err(UiFfiError::PermissionDenied {
                message: "cannot execute mutating action while app read-only ceiling is active"
                    .into(),
            });
        }
        ActionIntent::Dispatch {
            category,
            action_key,
            ..
        } => {
            let canonical = canonical_category_for_action_key(action_key);
            let is_write = category.is_write() || canonical != Some(ActionCategory::ReadNav);
            if coordinator.read_only_ceiling() && is_write {
                return Err(UiFfiError::PermissionDenied {
                    message: format!(
                        "cannot execute mutating action `{action_key}` while app read-only ceiling is active"
                    ),
                });
            }
            if matches!(
                action_key.as_str(),
                "view.save" | "view.write" | "view.delete" | "view.rerandomize"
            ) && !coordinator.can_write_views()
            {
                return Err(UiFfiError::PermissionDenied {
                    message: format!("app does not allow view write action `{action_key}`"),
                });
            }
            if matches!(
                category,
                ActionCategory::ConfigManage | ActionCategory::TaskControl
            ) {
                let caps = coordinator.capabilities();
                if !caps.local_management && !caps.remote_management {
                    return Err(UiFfiError::PermissionDenied {
                        message: format!(
                            "management authorization is required for action `{action_key}`"
                        ),
                    });
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Execute one `ActionWork` with live pairing verification, execution-time write ceiling
/// enforcement (protecting bridged actions too, P0-3), and durable pre-dispatch journal
/// checkpointing BEFORE any mutation executes on `Library` (P0-9).
async fn execute_action_work_with_journal_checkpoint(
    lib: &Library,
    store: &AppJournalCommandStore,
    coord: &AppCoordinator,
    work: ActionWork,
    action_snapshot: impl FnOnce() -> Option<ActionCenterSnapshot>,
) -> ActionReply {
    if matches!(work, ActionWork::PersistUnresolved { .. }) {
        return execute_action_work_with_store(lib, store, work).await;
    }

    let rating_work_id = match &work {
        ActionWork::ExecuteWorkRating { work_id, .. } => Some(work_id.clone()),
        ActionWork::ReconcileCommand {
            action_key,
            target_entity_id,
            ..
        } if matches!(
            action_key.as_str(),
            "work.rate"
                | "work.clearRating"
                | "work.clear_rating"
                | "work.undoRating"
                | "work.undo_rating"
        ) =>
        {
            Some(target_entity_id.clone())
        }
        _ => None,
    };

    if let Err(error) = coord.verify_library_pairing_ui().await {
        return match work {
            ActionWork::ExecuteCommand { command_id, .. }
            | ActionWork::ExecuteWorkRating { command_id, .. } => {
                ActionReply::Failed { command_id, error }
            }
            ActionWork::ReconcileCommand { command_id, .. } => ActionReply::Reconciled {
                command_id,
                outcome: classify_reconcile_precheck_error(error),
            },
            ActionWork::PersistUnresolved { .. } => unreachable!(),
        };
    }

    // Execution-time ceiling enforcement (P0-3: protects R2 Inspector -> ActionCenter bridge too!).
    match &work {
        ActionWork::ExecuteWorkRating { command_id, .. } if coord.read_only_ceiling() => {
            return ActionReply::Failed {
                command_id: command_id.clone(),
                error: UiError::permission_denied(
                    "work rating rejected at execution boundary: read-only ceiling is active",
                ),
            };
        }
        ActionWork::ExecuteCommand {
            command_id,
            category,
            action_key,
            ..
        } => {
            let canonical = canonical_category_for_action_key(action_key);
            let is_write = category.is_write() || canonical != Some(ActionCategory::ReadNav);
            if coord.read_only_ceiling() && is_write {
                return ActionReply::Failed {
                    command_id: command_id.clone(),
                    error: UiError::permission_denied(format!(
                        "action `{action_key}` rejected at execution boundary: read-only ceiling is active"
                    )),
                };
            }
            if matches!(
                action_key.as_str(),
                "view.save" | "view.write" | "view.delete" | "view.rerandomize"
            ) && !coord.can_write_views()
            {
                return ActionReply::Failed {
                    command_id: command_id.clone(),
                    error: UiError::permission_denied(format!(
                        "action `{action_key}` rejected at execution boundary: view writes disabled"
                    )),
                };
            }
            if matches!(
                category,
                ActionCategory::ConfigManage | ActionCategory::TaskControl
            ) {
                let caps = coord.capabilities();
                if !caps.local_management && !caps.remote_management {
                    return ActionReply::Failed {
                        command_id: command_id.clone(),
                        error: UiError::permission_denied(format!(
                            "action `{action_key}` rejected at execution boundary: management authorization required"
                        )),
                    };
                }
            }
        }
        _ => {}
    }

    // P0-9: Durable pre-dispatch checkpointing BEFORE executing any mutation on `Library`.
    let checkpointed_command_id: Option<String> = match &work {
        ActionWork::ExecuteWorkRating { command_id, .. } => {
            let checkpoint = match action_snapshot() {
                Some(snapshot) => {
                    let journal = store.current_journal();
                    journal
                        .checkpoint_rating(&store.workspace_id, &snapshot, &work)
                        .await
                }
                None => Err(UiError::new(
                    UiErrorCode::Closed,
                    "action center unavailable",
                )),
            };
            if let Err(error) = checkpoint {
                return ActionReply::Failed {
                    command_id: command_id.clone(),
                    error,
                };
            }
            Some(command_id.clone())
        }
        ActionWork::ExecuteCommand {
            command_id,
            category,
            action_key,
            frozen,
        } if category.is_write() => {
            let entry = OrdinaryJournalEntry {
                command_id: command_id.clone(),
                workspace_id: store.workspace_id.clone(),
                category: *category,
                action_key: action_key.clone(),
                target_entity_id: frozen.target_entity_id.clone(),
                frozen: frozen.clone(),
                idempotent_reconcilable: true,
                created_at_ms: portable_unix_ms().unwrap_or(0),
                status: JournalCommandStatus::Pending,
            };
            if let Err(error) = store.checkpoint_ordinary_pending(entry).await {
                return ActionReply::Failed {
                    command_id: command_id.clone(),
                    error,
                };
            }
            Some(command_id.clone())
        }
        _ => None,
    };

    let reply = match execute_action_work_with_store(lib, store, work).await {
        ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::ConfirmedFailed { error },
        } if is_transient_reconcile_error(&error) => ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::Unknown {
                reason: error.message,
            },
        },
        other => other,
    };

    match &reply {
        ActionReply::Succeeded {
            command_id,
            receipt,
        } => {
            let _ = store.remove_ordinary_command(command_id).await;
            coord.on_action_receipt(receipt, rating_work_id).await;
        }
        ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::ConfirmedSucceeded { receipt },
        } => {
            let _ = store.remove_ordinary_command(command_id).await;
            coord.on_action_receipt(receipt, rating_work_id).await;
        }
        ActionReply::Failed { command_id, .. }
        | ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::ConfirmedFailed { .. },
        } if checkpointed_command_id.as_deref() == Some(command_id.as_str())
            || matches!(reply, ActionReply::Reconciled { .. }) =>
        {
            let _ = store.remove_ordinary_command(command_id).await;
        }
        _ => {}
    }

    reply
}

/// Top-level UI session coordinator borrowing an existing `TroveLibrary` connection.
#[derive(uniffi::Object)]
pub struct TroveUiApp {
    library: Arc<TroveLibrary>,
    core_library: Arc<Library>,
    ui_client: Arc<tokio::sync::Mutex<Option<Client>>>,
    node_id: String,
    command_store: Arc<AppJournalCommandStore>,
    journal: Arc<Mutex<trove_ui::DualClassCommandJournal>>,
    workspace_files: workspace_store::WorkspaceFiles,
    closed: AtomicBool,
    registry: Arc<ChildRegistry>,
    coordinator: Arc<AppCoordinator>,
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
        let library_identity = compute_library_identity(&library.backing_identity());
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

        #[cfg(not(target_arch = "wasm32"))]
        let initial_journal = match command_store_path {
            Some(path) => {
                let journal_dir = std::path::Path::new(&path)
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map(|p| p.join(".trove-journal"))
                    .unwrap_or_else(|| std::path::PathBuf::from(".trove-journal"));
                trove_ui::DualClassCommandJournal::new(Arc::new(
                    trove_ui::JsonDirJournalStoragePort::with_ordinary_file(journal_dir, path),
                ))
            }
            None => trove_ui::DualClassCommandJournal::in_memory(),
        };
        #[cfg(target_arch = "wasm32")]
        let initial_journal = {
            let _ = command_store_path;
            trove_ui::DualClassCommandJournal::in_memory()
        };
        let journal = Arc::new(Mutex::new(initial_journal));
        let command_store = Arc::new(AppJournalCommandStore::new(journal.clone(), workspace_id));

        Ok(Arc::new(Self {
            library,
            core_library,
            ui_client: Arc::new(tokio::sync::Mutex::new(independent_client)),
            node_id: normalized_node,
            command_store,
            journal,
            workspace_files: workspace_store::WorkspaceFiles::default(),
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
        let workspace_store = self.workspace_files.open(store_path.as_deref());
        let drain_errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let in_flight = Arc::new(InFlightTracker::default());
        let fact_sink: Arc<OnceLock<EventLog<UiFactEvent>>> = Arc::new(OnceLock::new());

        let drv_store_path = store_path;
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

    /// Open a live `ViewSession` and atomically restore a serialized view pane context
    /// (`layout`, `path`/`column_path`, `query_override`/`query_override_json`, `selection`,
    /// `anchor`, optional `pixel_offset`, and device-local `list_column_prefs`), immediately
    /// issuing the initial or anchor-relocate page query (Apple P1 #8).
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
        self.coordinator.verify_library_pairing_ffi().await?;
        let (spec, ctx) = build_batch_view_context(
            &run_command_id,
            &work_ids,
            &batch_member_ids,
            &pending_sync_file_ids,
        )?;
        self.open_batch_view_inner(session_id, spec, ctx).await
    }

    /// Open a live D06 batch result view directly from a serialized `BatchViewOpenContext` JSON
    /// (e.g. produced by `TroveUiPortableManagement::view_this_batch_context_json()` or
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
    /// `trove_core::library::Library` and the configured `CommandPersistenceStore`
    /// (preventing multiple centers from clobbering each other's durable command store).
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
        self.coordinator.verify_library_pairing_ffi().await?;
        let permissions = self.coordinator.editor_permissions(can_publish_mounts);
        let workspace_id = self.core_library.space().workspace_id.clone();
        let (mut initial, initial_orig_published, ledger_key) = match existing_view_id {
            Some(view_ref) => {
                if view_ref.trim().is_empty() {
                    return Err(UiFfiError::invalid_input(
                        "existing_view_id must be non-empty when provided",
                    ));
                }
                let resolved = self.coordinator.resolve_view_for_host(&view_ref).await?;
                match resolved.persisted_item_id {
                    Some(item_id) => {
                        let (record, version) =
                            read_consistent_view_record(&self.core_library, &item_id).await?;
                        let orig_pub = record.spec.mount.as_ref().is_some_and(|m| m.publish);
                        let key = PendingSaveAsKey::new(workspace_id, Some(item_id));
                        (
                            ViewEditorSession::from_record(&record, Some(version), permissions),
                            orig_pub,
                            key,
                        )
                    }
                    None => {
                        let key = PendingSaveAsKey::new(
                            workspace_id,
                            Some(format!("builtin:{}", resolved.view_id)),
                        );
                        (
                            ViewEditorSession::for_new_spec(resolved.spec, permissions),
                            false,
                            key,
                        )
                    }
                }
            }
            None => {
                let mut template = self
                    .coordinator
                    .resolve_view_for_host("recent_imports")
                    .await?
                    .spec;
                template.name = "Untitled View".into();
                template.mount = None;
                let key = PendingSaveAsKey::new(workspace_id, None);
                (
                    ViewEditorSession::for_new_spec(template, permissions),
                    false,
                    key,
                )
            }
        };

        // Rehydrate any unresolved/uncertain Save-As command retained across prior editor close/drop.
        let save_as_ledger = self.coordinator.save_as_ledger.clone();
        if let Some(retained) = save_as_ledger.get_for_key(&ledger_key) {
            initial = initial.with_pending_save_as(Some(retained));
        }

        let mut store = Store::new(initial);
        if self.coordinator.read_only_ceiling() {
            let _ = store.dispatch(Input::Send(ViewEditorIntent::SetReadOnlyCeiling {
                read_only: true,
            }));
        }

        let driver_lib = self.core_library.clone();
        let coordinator = self.coordinator.clone();
        let original_published_mount = Arc::new(AtomicBool::new(initial_orig_published));
        let drv_orig_published = original_published_mount.clone();
        let checkpoints = save_as::Checkpoints::default();
        let writer_checkpoints = checkpoints.clone();
        let drv_ledger = save_as_ledger.clone();
        let drv_ledger_key = ledger_key.clone();
        let session = UiSession::start_from_store(
            store,
            |_: &ViewEditorSnapshot| 0,
            |view, _| serde_json::to_string(view),
            rows::Layout::Plain,
            Delivery::Internal,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let coord = coordinator.clone();
                let orig_published = drv_orig_published.clone();
                let ledger = drv_ledger.clone();
                let key = drv_ledger_key.clone();
                let save_cmd_id = match &work {
                    ViewEditorWork::SaveView { command_id, .. }
                    | ViewEditorWork::SaveAsView { command_id, .. } => Some(command_id.clone()),
                    ViewEditorWork::RunIsolatedPreview { .. } => None,
                };
                let checkpoint = if let ViewEditorWork::SaveAsView {
                    ref command_id,
                    ref source_item_id,
                    ref new_name,
                    ref spec,
                } = work
                {
                    Some(writer_checkpoints.begin(
                        &ledger,
                        &coord.library_identity,
                        key,
                        PendingSaveAsCommand {
                            command_id: command_id.clone(),
                            source_item_id: source_item_id.clone(),
                            new_name: new_name.clone(),
                            spec: (**spec).clone(),
                            awaiting_reconcile: true,
                            reason: Some("in_flight_save_as".into()),
                        },
                    ))
                } else {
                    None
                };
                let save_as_cmd_id = checkpoint.as_ref().and(save_cmd_id.clone());
                async move {
                    // Retain the command claim until the executor has finished
                    // or its cancellation guard has completed.
                    let _claim = match checkpoint {
                        Some(Err(error)) => return Ok(ViewEditorReply::SaveFailed { error }),
                        Some(Ok(mut claim)) => {
                            if !claim.persisted().await {
                                if let Some(id) = &save_as_cmd_id {
                                    ledger
                                        .mark_uncertain(id, "local checkpoint unavailable".into());
                                }
                                return Ok(ViewEditorReply::SaveFailed {
                                    error: UiError::new(
                                        UiErrorCode::Unavailable,
                                        "save-as checkpoint unavailable, write not sent",
                                    ),
                                });
                            }
                            Some(claim)
                        }
                        None => None,
                    };
                    if let Err(error) = coord.verify_library_pairing_ui().await {
                        if let Some(ref cmd_id) = save_as_cmd_id {
                            return Ok(ViewEditorReply::SaveFailed {
                                error: ledger.save_as_failed(cmd_id, error),
                            });
                        }
                        return Ok(match work {
                            ViewEditorWork::RunIsolatedPreview { .. } => {
                                ViewEditorReply::PreviewFailed { error }
                            }
                            ViewEditorWork::SaveView { .. } | ViewEditorWork::SaveAsView { .. } => {
                                ViewEditorReply::SaveFailed { error }
                            }
                        });
                    }
                    match &work {
                        ViewEditorWork::SaveView { spec, .. } => {
                            let live_perms = coord.editor_permissions(can_publish_mounts);
                            if let Err(error) = live_perms
                                .check_save_allowed(spec, orig_published.load(Ordering::Acquire))
                            {
                                return Ok(ViewEditorReply::SaveFailed { error });
                            }
                        }
                        ViewEditorWork::SaveAsView { spec, .. } => {
                            let live_perms = coord.editor_permissions(can_publish_mounts);
                            if let Err(error) = live_perms.check_save_allowed(spec, false) {
                                if let Some(ref cmd_id) = save_as_cmd_id {
                                    ledger.settle_command_id(cmd_id);
                                }
                                return Ok(ViewEditorReply::SaveFailed { error });
                            }
                        }
                        ViewEditorWork::RunIsolatedPreview { .. } => {}
                    }
                    let reply = execute_view_editor_work(&lib, work).await;
                    if let Some(ref cmd_id) = save_as_cmd_id {
                        match reply {
                            ViewEditorReply::SavedAs { .. } => ledger.settle_command_id(cmd_id),
                            ViewEditorReply::SaveFailed { error } => {
                                return Ok(ViewEditorReply::SaveFailed {
                                    error: ledger.save_as_failed(cmd_id, error),
                                });
                            }
                            _ => {}
                        }
                    }
                    match &reply {
                        ViewEditorReply::Saved {
                            record,
                            new_version,
                        } => {
                            orig_published.store(
                                record.spec.mount.as_ref().is_some_and(|m| m.publish),
                                Ordering::Release,
                            );
                            let commit_id = save_cmd_id
                                .filter(|id| !id.trim().is_empty())
                                .unwrap_or_else(|| format!("view:save:{}", record.item_id));
                            coord.on_view_save(commit_id, new_version.clone()).await;
                        }
                        ViewEditorReply::SavedAs {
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
                    Ok(reply)
                }
            },
        )?;
        let handle = Arc::new(TroveUiViewEditor {
            session,
            coordinator: self.coordinator.clone(),
            requested_can_publish_mounts: can_publish_mounts,
            ledger: save_as_ledger,
            ledger_key,
            checkpoints,
        });
        self.registry.register_view_editor_async(&handle).await?;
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
                // Keep room for the next step of the five-phase close. The
                // private read drain owns the first handoff until it settles.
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
                                    error: MediaStageError {
                                        kind: MediaStageErrorKind::Unavailable,
                                        message: "no active media session for generation".into(),
                                        error_id: None,
                                        can_retry_in_place: true,
                                    },
                                });
                            };
                            // Accepting `MediaCommand::Seek` acknowledges the seek command on the
                            // Rust media session; `MediaStageSession` intentionally keeps
                            // `restore_pending_position_ms` armed across `SeekCompleted` until
                            // playback actually settles via `RestorePositionSettled`, non-zero
                            // playback observation, or an explicit user `Seek`.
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
                        // Platform-owned directives: NEVER fabricate instant success. The host
                        // observes these via `pending_work_json()` / snapshot / `facts()` and
                        // must settle them via `complete_work_json(task_id, reply_json)`.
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
                        if changed.is_err() || view_rx.borrow_and_update().is_none(){break;}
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
                    let fulfilled = tokio::select! {biased;
                        _=bridge_stop.cancelled()=>break,
                        intent=fulfill_media_stage_boundary_request(&bridge_core,&session_id,generation,&fact,limit)=> intent,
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

    /// Open a unified Rust `TroveUiCoordinatorHandle` (Sinks 1–5, 8, 9a) built on R2
    /// `SessionGroup` + `CloseBarrier` + declarative `RouteTable` / `Bridge`, R3 thumbnail
    /// batching, and R4 debounce + out-of-lock `Calls` revocation.
    ///
    /// Enforces strict single-root ownership per workspace instance (`Idle -> Opening -> Active ->
    /// Closing -> Closed`). Concurrent opens while `Opening`, `Active`, or `Closing` are rejected
    /// with [`UiFfiError::FailedPrecondition`]; mid-init failures drain any partially initialized
    /// resources before rolling back the slot.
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
        let initial_workspace = match persisted_workspace_json {
            Some(json) => {
                let snap: WorkspaceSnapshot =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                WorkspaceSession::from_persisted_snapshot(snap)
            }
            None => {
                load_workspace_or_new(self.library.workspace_id(), workspace_store_path.as_deref())?
            }
        };
        let ws_store = self.workspace_files.open(workspace_store_path.as_deref());
        let handle = TroveUiCoordinatorHandle::start(
            self.node_id.clone(),
            self.library.workspace_id().to_owned(),
            self.library.clone(),
            self.core_library.clone(),
            self.coordinator.clone(),
            self.command_store.clone(),
            ws_store,
            workspace_store_path,
            initial_workspace,
        )
        .await?;
        match self.registry.activate_coordinator(open_guard, &handle) {
            Ok(_close_hook) => Ok(handle),
            Err((open_guard, err)) => {
                // Drain all partially initialized engines/stores/tasks BEFORE releasing the
                // `Opening` reservation so a subsequent open observes zero leaked resources.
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

    /// Open a portable management business core driven by a platform transport executor
    /// callback (`UnixUds` / `HttpsConnect` / `WebWorkerBridge`, Sink 10b).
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

    /// Open a standalone dual-class command journal handle backed by a native directory
    /// (or in-memory when `storage_dir` is `None` or on WASM, Sink 9b + Sink 10a).
    pub fn open_command_journal(
        &self,
        storage_dir: Option<String>,
    ) -> Result<Arc<TroveUiCommandJournal>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let journal = match storage_dir {
            Some(dir) => storage::make_native_or_memory_journal(Some(&dir))?,
            None => self
                .journal
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        };
        Ok(TroveUiCommandJournal::from_journal(journal))
    }

    /// Open a dual-class command journal backed by a foreign [`UiStoragePort`] callback
    /// (usable by WASM OPFS / IndexedDB or custom Native persistence, Sink 9b + Sink 10a).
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
            trove_ui::DualClassCommandJournal::new(adapter),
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
            .replace_journal(trove_ui::DualClassCommandJournal::new(adapter));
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

    /// Open a portable `TroveUiSubscriptions` session (available on BOTH native and
    /// `wasm32-unknown-unknown`) wrapping Rust's `SubscriptionOps` state machine on `UiSession(Engine)`.
    ///
    /// Binds authorization strictly to the resolved target `node_id` and enforces
    /// `read_only_ceiling` and target-node management authorization fail-closed: if the app is
    /// read-only or the target node is not authorized, `can_manage` initializes to `false` and
    /// mutating intents are rejected with `UiFfiError::PermissionDenied`.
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

    /// Open a portable `TroveUiRoutes` session (available on BOTH native and
    /// `wasm32-unknown-unknown`) wrapping Rust's `RouteOps` state machine on `UiSession(Engine)`.
    ///
    /// Binds authorization strictly to the resolved target `node_id` and enforces
    /// `read_only_ceiling` and target-node management authorization fail-closed. Write-only
    /// subscribe URLs and import payloads are NEVER serialized into observable snapshots or
    /// `facts()`; authorized hosts claim executable work strictly once via
    /// `take_pending_work_json()`.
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

    /// Resolve any view reference (persisted UUID or canonical built-in sidebar alias) strictly
    /// via `trove_ui::driver::resolve_view_reference`, returning JSON
    /// `{"view_id": "...", "persisted_item_id": "...", "spec": {...}}`.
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

    /// Update explicit local/remote management authorization state (useful across both native
    /// dual-target transitions and `wasm32` web hosts), broadcasting updated capabilities to live
    /// `TroveUiConnection`, `TroveUiActivity`, and open `TroveUiViewEditor` sessions.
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

    /// Enforce or lift a read-only ceiling across this `TroveUiApp`, propagating immediately to
    /// all live `TroveUiView` sessions, the shared `TroveUiActionCenter`, and ALL open
    /// `TroveUiViewEditor` sessions (E05/G02).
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

    /// Update whether this `TroveUiApp` holds view-definition write authorization, propagating
    /// immediately to all live `TroveUiView` sessions and ALL open `TroveUiViewEditor` sessions.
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

    /// Resume a paused management job by `run_command_id` through the active attached management
    /// or activity session (C04/D05).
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

    /// Return combined builtin + persisted `trove:view` specs JSON (`{"builtin": [...], "persisted": [...]}`)
    /// for sidebar navigation and the view editor.
    ///
    /// Resolves every built-in preset strictly through `trove_ui::driver::resolve_view_reference`
    /// so user-created views with matching names or sources can NEVER hijack canonical built-in IDs.
    pub async fn list_views_json(&self) -> Result<String, UiFfiError> {
        let guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        // A local SQL query can exceed the Swift cooperative executor's stack.
        // Keep factory admission until the Rust task (including cancellation) exits.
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

    /// Build and dispatch a row-level `available_actions` command from `view`'s current live
    /// `ViewSnapshot` directly through this app's shared `TroveUiActionCenter`, binding
    /// `previous_rating100` and OCC `expected_version` strictly from the row's consistent
    /// snapshot `(current_rating100, work_version)` pair.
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

    /// Stable, opaque partition for host persistence. Never use a display name
    /// or a workspace id alone to select a command ledger.
    pub fn save_as_library_identity(&self) -> String {
        self.coordinator.library_identity.clone()
    }

    /// Export all unresolved Save-As command entries retained in this app's shared ledger as JSON
    /// scoped to this library's stable identity for safe persistence across process restarts.
    pub fn export_pending_save_as_ledger_json(&self) -> Result<String, UiFfiError> {
        // A disconnected library cannot admit work. Its app can still checkpoint its own
        // in-memory ledger until app close seals admission and waits for this guard.
        let _guard = self.registry.enter_app_operation()?;
        self.coordinator.save_as_ledger.export_json(
            &self.coordinator.library_identity,
            &self.coordinator.workspace_id,
        )
    }

    /// Restore previously persisted unresolved Save-As command entries into this app's shared
    /// ledger after verifying the exported ledger's stable library identity and workspace match.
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

    /// Return any unsettled claimed management tasks retained by `TroveUiApp` after a
    /// `TroveUiSubscriptions`, `TroveUiRoutes`, or `TroveUiPortableManagement` handle was dropped
    /// (`[{"domain": "subscriptions"|"routes"|"activity", "task_id": u64}]`, P0-1).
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

    /// Acknowledge host-side cancellation of a claimed management task retained in `ChildRegistry`
    /// even after its public session handle was dropped, unblocking graceful drain without
    /// ever force-cancelling claimed host work (P0-1).
    pub fn acknowledge_retained_management_cancellation(
        &self,
        domain: String,
        task_id: u64,
    ) -> Result<bool, UiFfiError> {
        self.registry.acknowledge_retained_task(&domain, task_id)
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
                let retained_action_center = self.retained_action_center.clone();
                #[cfg(unix)]
                let online_media = self.online_media.clone();
                let handle = rust_runtime::spawn(async move {
                    // Wait for every in-flight factory to either register or drain its rejected child.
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

/// Pure-Rust single-root coordinator lifecycle hooks and inspection helpers (non-UniFFI).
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
    /// `TroveLibrary` (e.g. remote NAS execution node) independently of this app's local Library.
    ///
    /// Live-verifies local daemon pairing before opening the session so a disabled or revoked
    /// local pairing always fails closed even if remote bearer/management tokens are still valid.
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

        // Forward live Library changes into the ViewSession so refresh banners and staleness stay exact.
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

fn default_mime_for_kind(kind: MediaItemKind) -> &'static str {
    match kind {
        MediaItemKind::Image => "image/png",
        MediaItemKind::Video => "video/mp4",
        MediaItemKind::Audio => "audio/mpeg",
        MediaItemKind::Comic | MediaItemKind::Other => "application/octet-stream",
    }
}

fn is_transient_reconcile_error(error: &UiError) -> bool {
    matches!(
        error.code,
        UiErrorCode::Closed
            | UiErrorCode::Unavailable
            | UiErrorCode::DeadlineExceeded
            | UiErrorCode::ResourceExhausted
            | UiErrorCode::Cancelled
            | UiErrorCode::OutcomeUnknown
    )
}

fn classify_reconcile_precheck_error(error: UiError) -> ReconcileOutcome {
    if is_transient_reconcile_error(&error) {
        ReconcileOutcome::Unknown {
            reason: error.message,
        }
    } else if matches!(
        error.code,
        UiErrorCode::Conflict | UiErrorCode::VersionChanged
    ) {
        ReconcileOutcome::Conflict { error }
    } else {
        ReconcileOutcome::ConfirmedFailed { error }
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

fn media_host_generation(work: &MediaStageWork) -> Option<u64> {
    match work {
        MediaStageWork::RetireNativeMedia { generation, .. } => Some(*generation),
        MediaStageWork::StopAudio {
            media_generation, ..
        } => Some(media_generation.unwrap_or(0)),
        MediaStageWork::ReleaseSurfaces { .. } | MediaStageWork::AwaitBackendClose { .. } => {
            Some(0)
        }
        MediaStageWork::OpenMedia { .. }
        | MediaStageWork::SetPlayback { .. }
        | MediaStageWork::SeekMedia { .. }
        | MediaStageWork::ApplyAudio { .. }
        | MediaStageWork::DrainReads { .. }
        | MediaStageWork::CloseRustReader { .. } => None,
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct ViewViewportAnchor {
    first_visible_row_id: String,
    pixel_offset: f64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetViewportAnchorWire {
    kind: String,
    #[serde(default)]
    first_visible_row_id: Option<String>,
    #[serde(default)]
    visible_row_ids: Vec<String>,
    #[serde(default)]
    pixel_offset: Option<f64>,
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
    pixel_offset: Option<f64>,
    #[serde(default)]
    list_column_prefs: Option<ListColumnPreferences>,
}

fn parse_view_open_context(
    context_json: &str,
    default_layout: ViewLayout,
) -> Result<(ViewIntent, Option<ViewViewportAnchor>), UiFfiError> {
    let raw: ViewOpenContextInput =
        serde_json::from_str(context_json).map_err(UiFfiError::invalid_json)?;
    if let Some(px) = raw.pixel_offset
        && !px.is_finite()
    {
        return Err(UiFfiError::invalid_input(
            "pixel_offset must be a finite number",
        ));
    }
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
    let viewport_anchor = anchor.as_ref().and_then(|row_id| {
        raw.pixel_offset.map(|pixel_offset| ViewViewportAnchor {
            first_visible_row_id: row_id.clone(),
            pixel_offset,
        })
    });
    let path = raw.path.or(raw.column_path).unwrap_or_default();
    Ok((
        ViewIntent::RestoreContext {
            layout: raw.layout.unwrap_or(default_layout),
            path,
            query_override,
            selection: raw.selection,
            anchor,
            list_column_prefs: raw.list_column_prefs,
        },
        viewport_anchor,
    ))
}

// ============================================================================
// TroveUiWorkspace
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiWorkspace {
    session: UiSession<WorkspaceSession>,
    workspace_store: Arc<workspace_store::WorkspaceStore>,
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
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_work_json()
    }
    pub async fn complete_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<UiWorkResult, UiFfiError> {
        let reply: WorkspaceReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive(task, reply).await
    }

    pub async fn reconcile_work(&self) -> Result<UiWorkState, UiFfiError> {
        self.session.reconcile().await
    }
    pub fn work_disposition(&self, task: UiTaskRef) -> Result<UiWorkDisposition, UiFfiError> {
        self.session.disposition(task)
    }
    pub fn acknowledge_work(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        self.session.acknowledge(task)
    }
    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: WorkspaceIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    /// Return the most recent workspace disk persistence error if persistence failed.
    pub fn last_persist_error(&self) -> Option<String> {
        self.workspace_store.last_error()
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
            Some(json) => {
                serde_json::from_str::<LayoutChrome>(&json).map_err(UiFfiError::invalid_json)?
            }
            None => LayoutChrome::net(),
        };
        let view = self.session.current_view()?;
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
        let session = self.session.clone();
        let workspace_store = self.workspace_store.clone();
        let drain_errors = self.drain_errors.clone();
        let in_flight = self.in_flight.clone();
        self.session
            .close_once(async move {
                let mut errors = Vec::new();
                if let Err(error) = session.cleanup(WorkspaceIntent::CloseWorkspace).await {
                    errors.push(format!("workspace close was not admitted: {error}"));
                }
                in_flight.wait_zero().await;
                if let Some(err) = workspace_store.last_error() {
                    errors.push(err);
                }
                {
                    let mut drained = drain_errors.lock().unwrap_or_else(|err| err.into_inner());
                    errors.extend(std::mem::take(&mut *drained));
                }
                if weft_core::timeout(
                    MEDIA_STAGE_CLOSE_TIMEOUT,
                    session.wait_until_no_pending_work(session.subscribe_views(), |_| true),
                )
                .await
                .is_err()
                {
                    errors.push("workspace directives did not drain before shutdown".into());
                }
                let shutdown = session.shutdown().await;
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
    session: Arc<UiSession<ViewSession>>,
    coordinator: Arc<AppCoordinator>,
    effective_spec: Arc<Mutex<ViewSpec>>,
    directory_mount: Arc<Mutex<Option<DirectoryMountContext>>>,
    viewport_anchor: Mutex<Option<ViewViewportAnchor>>,
    requested_read_only: AtomicBool,
    requested_write_authorization: AtomicBool,
    canonical_alias: Option<BuiltinViewAlias>,
    watch_cancel: CancellationToken,
    watch_task: Arc<Mutex<Option<TaskHandle<()>>>>,
}

impl TroveUiView {
    async fn sync_live_permissions(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let effective_ro = self.requested_read_only.load(Ordering::Acquire)
            || self.coordinator.read_only_ceiling();
        let effective_write = self.requested_write_authorization.load(Ordering::Acquire)
            && self.coordinator.can_write_views()
            && !effective_ro;
        let _ = self
            .session
            .dispatch(ViewIntent::SetReadOnlyCeiling {
                read_only: effective_ro,
            })
            .await?;
        self.session
            .dispatch(ViewIntent::SetWriteAuthorization {
                can_write_views: effective_write,
            })
            .await
    }
    fn canonical_alias(&self) -> Option<BuiltinViewAlias> {
        self.canonical_alias
    }

    fn record_effective_spec(&self, spec: ViewSpec) {
        *self
            .effective_spec
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = spec;
    }

    fn current_effective_spec(&self) -> ViewSpec {
        self.effective_spec
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    fn update_viewport_anchor_state(
        &self,
        first_visible_row_id: Option<&str>,
        visible_row_ids: &[String],
        pixel_offset: Option<f64>,
    ) -> Result<(), UiFfiError> {
        if let Some(px) = pixel_offset
            && !px.is_finite()
        {
            return Err(UiFfiError::invalid_input(
                "pixel_offset must be a finite number",
            ));
        }
        let mut slot = self
            .viewport_anchor
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        match first_visible_row_id.filter(|id| !id.trim().is_empty()) {
            Some(row_id) => {
                let offset = match pixel_offset {
                    Some(px) => px,
                    None => slot
                        .as_ref()
                        .filter(|existing| existing.first_visible_row_id == row_id)
                        .map_or(0.0, |existing| existing.pixel_offset),
                };
                *slot = Some(ViewViewportAnchor {
                    first_visible_row_id: row_id.to_owned(),
                    pixel_offset: offset,
                });
            }
            None if visible_row_ids.is_empty() => {
                *slot = None;
            }
            None => {}
        }
        Ok(())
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

    /// Each reader owns an independent revision. A skipped commit always yields a reset.
    pub fn row_updates(&self) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
        self.session.row_updates()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ViewIntent = match serde_json::from_str(&intent_json) {
            Ok(intent) => intent,
            Err(orig_err) => {
                if let Ok(wire) = serde_json::from_str::<SetViewportAnchorWire>(&intent_json)
                    && matches!(wire.kind.as_str(), "set_viewport_anchor" | "set_visible")
                {
                    let visible_row_ids = if wire.visible_row_ids.is_empty() {
                        wire.first_visible_row_id.iter().cloned().collect()
                    } else {
                        wire.visible_row_ids
                    };
                    return self
                        .set_viewport_anchor(
                            wire.first_visible_row_id,
                            visible_row_ids,
                            wire.pixel_offset,
                        )
                        .await;
                }
                return Err(UiFfiError::invalid_json(orig_err));
            }
        };
        let intent = trove_ui::driver::prepare_view_intent(intent);
        match &intent {
            ViewIntent::SetReadOnlyCeiling { read_only } => {
                return self.set_read_only_ceiling(*read_only).await;
            }
            ViewIntent::SetWriteAuthorization { can_write_views } => {
                return self.set_write_authorization(*can_write_views).await;
            }
            ViewIntent::ChangeQuery { spec, .. }
            | ViewIntent::SaveDefinition { spec }
            | ViewIntent::DefinitionRefreshed { spec, .. }
            | ViewIntent::DefinitionVersionedRefreshed { spec, .. } => {
                self.record_effective_spec((**spec).clone());
            }
            ViewIntent::SetVisible {
                first_visible_row_id,
                visible_row_ids,
            } => {
                self.update_viewport_anchor_state(
                    first_visible_row_id.as_deref(),
                    visible_row_ids,
                    None,
                )?;
            }
            _ => {}
        }
        self.session.dispatch(intent).await
    }

    /// Record the viewport's first visible row ID, visible row window, and pixel offset without
    /// breaking `ViewIntent` strict deserialization, while forwarding `ViewIntent::SetVisible`
    /// into `ViewSession` for anchor tracking and window prefetch.
    pub async fn set_viewport_anchor(
        &self,
        first_visible_row_id: Option<String>,
        visible_row_ids: Vec<String>,
        pixel_offset: Option<f64>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.update_viewport_anchor_state(
            first_visible_row_id.as_deref(),
            &visible_row_ids,
            pixel_offset,
        )?;
        self.session
            .dispatch(ViewIntent::SetVisible {
                first_visible_row_id,
                visible_row_ids,
            })
            .await
    }

    /// Return the most recently reported viewport anchor (`{"first_visible_row_id": ..., "pixel_offset": ...}`)
    /// as JSON for scroll/layout continuity across sliding-window page evictions.
    pub fn viewport_anchor_json(&self) -> Result<Option<String>, UiFfiError> {
        let _ = self.session.snapshot()?;
        let guard = self
            .viewport_anchor
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        match guard.as_ref() {
            Some(anchor) => serde_json::to_string(anchor)
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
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
            .dispatch(trove_ui::driver::prepare_view_intent(
                ViewIntent::RunAction {
                    action_key,
                    row_id,
                    command_id,
                    payload,
                },
            ))
            .await
    }

    /// Enforce or lift a read-only ceiling on this `ViewSession` (blocks `"view.rerandomize"`
    /// before emitting any durable write work). Cannot lower an active app-level read-only ceiling.
    pub async fn set_read_only_ceiling(
        &self,
        read_only: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.requested_read_only.store(read_only, Ordering::Release);
        self.sync_live_permissions().await
    }

    /// Update whether this `ViewSession` holds view-definition write authorization.
    /// Cannot escalate above app-level `can_write_views` or active `read_only_ceiling`.
    pub async fn set_write_authorization(
        &self,
        can_write_views: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.requested_write_authorization
            .store(can_write_views, Ordering::Release);
        self.sync_live_permissions().await
    }

    /// Build the exact Rust `MediaSequenceSource` JSON reflecting this view's active mode
    /// (`view`, `search`, `directory`, or `batch`) for passing to `resolve_media_sequence_json`
    /// or `open_media_sequence` (B03).
    pub fn media_sequence_source_json(&self) -> Result<String, UiFfiError> {
        let (_, _, source) = self.media_sequence_source()?;
        serde_json::to_string(&source).map_err(UiFfiError::serialization)
    }

    pub async fn close(&self) -> UiCloseReport {
        let session = self.session.clone();
        let watch_cancel = self.watch_cancel.clone();
        let watch_task = self.watch_task.clone();
        self.session
            .close_once(async move {
                watch_cancel.cancel();
                let task = watch_task
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .take();
                if let Some(handle) = task {
                    handle.cancel();
                    let _ = handle.wait().await;
                }
                let _ = session.cleanup(ViewIntent::Close).await;
                session.shutdown().await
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
    session: UiSession<InspectorSession>,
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
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: InspectorIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    pub async fn close(&self) -> UiCloseReport {
        let session = self.session.clone();
        self.session
            .close_once(async move {
                let _ = session.cleanup(InspectorIntent::Close).await;
                session.shutdown().await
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
    session: UiSession<ActionCenter>,
    core_library: Arc<Library>,
    coordinator: Arc<AppCoordinator>,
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
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let mut intent: ActionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        enforce_action_intent_permissions(&mut intent, &self.coordinator)?;
        self.session.dispatch(intent).await
    }

    /// Build and dispatch a row-level `available_actions` command from `view`'s current live
    /// `ViewSnapshot` directly through this `ActionCenter`, binding `previous_rating100` and
    /// OCC `expected_version` strictly from the row's consistent `(current_rating100, work_version)`.
    pub async fn dispatch_view_row_action(
        &self,
        view: Arc<TroveUiView>,
        target: UiRowActionTarget,
        action_key: String,
        command_id: String,
        payload_json: Option<String>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if !Arc::ptr_eq(&view.coordinator, &self.coordinator) {
            return Err(UiFfiError::invalid_input(
                "view does not belong to this TroveUiApp instance",
            ));
        }
        if target.row_id.trim().is_empty()
            || action_key.trim().is_empty()
            || command_id.trim().is_empty()
        {
            return Err(UiFfiError::invalid_input(
                "row_id, action_key, and command_id must be non-empty",
            ));
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        let snapshot = view.session.current_view()?;
        // Enforce BOTH App-level AND View-level read-only and capability permissions fail-closed.
        let category = canonical_category_for_action_key(&action_key);
        let is_write = category.is_none_or(|c| c.is_write());
        if self.coordinator.read_only_ceiling() && is_write {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "cannot execute mutating row action `{action_key}` while app read-only ceiling is active"
                ),
            });
        }
        if matches!(
            action_key.as_str(),
            "view.save" | "view.write" | "view.delete" | "view.rerandomize"
        ) && !self.coordinator.can_write_views()
        {
            return Err(UiFfiError::PermissionDenied {
                message: format!("app does not allow view write action `{action_key}`"),
            });
        }
        if matches!(
            category,
            Some(ActionCategory::ConfigManage | ActionCategory::TaskControl)
        ) {
            let caps = self.coordinator.capabilities();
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
            let spec = view.current_effective_spec();
            *active_filter_may_exclude =
                !snapshot.search.is_active && query_depends_on_rating(&spec.query);
        }
        self.session.dispatch(intent).await
    }

    /// Gracefully flush any unresolved commands to the durable command store before shutdown.
    pub async fn close(&self) -> UiCloseReport {
        let session = self.session.clone();
        self.session
            .close_once(async move {
                let rx = session.subscribe_views();
                let already_closed = session.current_view().is_ok_and(|v| v.closed);
                if !already_closed {
                    let _ = session.cleanup(ActionIntent::Close).await;
                    session.wait_view_until(rx, |v| v.closed).await;
                }
                let mut errors = Vec::new();
                if let Ok(view) = session.current_view()
                    && let Some(persist_err) = view.last_persist_error
                {
                    errors.push(persist_err.message);
                }
                let shutdown = session.shutdown().await;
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
    session: UiSession<ViewEditorSession>,
    coordinator: Arc<AppCoordinator>,
    requested_can_publish_mounts: bool,
    ledger: SaveAsLedgerStore,
    ledger_key: PendingSaveAsKey,
    checkpoints: save_as::Checkpoints,
}

impl TroveUiViewEditor {
    async fn sync_live_permissions(&self) {
        let read_only = self.coordinator.read_only_ceiling();
        let permissions = self
            .coordinator
            .editor_permissions(self.requested_can_publish_mounts);
        let _ = self
            .session
            .dispatch(ViewEditorIntent::SetReadOnlyCeiling { read_only })
            .await;
        let _ = self
            .session
            .dispatch(ViewEditorIntent::SetPermissions { permissions })
            .await;
    }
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
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let mut intent: ViewEditorIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        intent = trove_ui::driver::prepare_editor_intent(
            intent,
            self.session.current_view()?.pending_save_as.as_ref(),
        );
        match &mut intent {
            ViewEditorIntent::SetPermissions { permissions } => {
                let ceiling = self
                    .coordinator
                    .editor_permissions(self.requested_can_publish_mounts);
                permissions.can_write_views =
                    permissions.can_write_views && ceiling.can_write_views;
                permissions.can_publish_mounts =
                    permissions.can_publish_mounts && ceiling.can_publish_mounts;
                permissions.allow_management_actions =
                    permissions.allow_management_actions && ceiling.allow_management_actions;
                permissions
                    .granted_action_permissions
                    .retain(|perm| ceiling.granted_action_permissions.contains(perm));
                permissions
                    .denied_field_keys
                    .extend(ceiling.denied_field_keys.iter().cloned());
            }
            ViewEditorIntent::SetReadOnlyCeiling { read_only } => {
                *read_only = *read_only || self.coordinator.read_only_ceiling();
            }
            _ => {}
        }
        self.session.dispatch(intent).await
    }

    /// After a Save-As dispatch, persist the whole app ledger for this
    /// library. Re-read the checkpoint if the first response was lost.
    pub fn save_as_checkpoint(&self) -> Result<Option<UiSaveAsCheckpoint>, UiFfiError> {
        Ok(self.checkpoints.current())
    }

    /// Pass the exact committed bytes, or None on storage failure. A stale
    /// token cannot authorize another attempt, even for the same command id.
    pub fn confirm_save_as_checkpoint(
        &self,
        token: String,
        committed_ledger_json: Option<String>,
    ) -> Result<bool, UiFfiError> {
        self.checkpoints
            .confirm(&token, committed_ledger_json.as_deref())
    }

    /// Reconcile any unresolved Save-As command retained across timeout, cancel, or editor reopen
    /// using the exact original `command_id`.
    pub async fn reconcile_pending_save_as(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session
            .dispatch(ViewEditorIntent::ReconcilePendingSaveAs)
            .await
    }

    /// Return any unresolved Save-As command tracked by this editor or the shared app ledger as JSON.
    pub fn pending_save_as_json(&self) -> Result<Option<String>, UiFfiError> {
        let pending = self
            .session
            .current_view()
            .ok()
            .and_then(|v| v.pending_save_as)
            .filter(|cmd| !self.ledger.is_settled(&cmd.command_id))
            .or_else(|| self.ledger.get_for_key(&self.ledger_key));
        match pending {
            Some(cmd) => serde_json::to_string(&cmd)
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
    }

    pub async fn close(&self) -> UiCloseReport {
        let session = self.session.clone();
        let ledger = self.ledger.clone();
        let ledger_key = self.ledger_key.clone();
        self.session
            .close_once(async move {
                let _ = session.cleanup(ViewEditorIntent::Cancel).await;
                if let Ok(view) = session.current_view()
                    && let Some(pending) = view.pending_save_as
                {
                    ledger.retain_on_close(ledger_key.clone(), pending);
                }
                session.shutdown().await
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
        if let Ok(view) = self.session.current_view()
            && let Some(pending) = view.pending_save_as
            && (pending.awaiting_reconcile || matches!(view.phase, ViewEditorPhase::Saving))
        {
            self.ledger
                .retain_on_close(self.ledger_key.clone(), pending);
        }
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

#[derive(Clone, Debug, PartialEq, Eq)]
struct SyncedStageSignature {
    tab_id: String,
    binding: MediaPaneBinding,
    is_playing: bool,
    position_ms: u64,
    restore_pending: bool,
    position_is_explicit: bool,
}

async fn sync_media_stage_binding(
    stage_session: &Arc<UiSession<MediaStageSession>>,
    binding_slot: &WorkspaceStageBindingSlot,
    last_synced: &mut Option<SyncedStageSignature>,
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
    let kind_changed_to_audible = last_synced.as_ref().is_some_and(|prev| {
        !prev.binding.media_kind.supports_audio() && target.media_kind.supports_audio()
    });
    let activate_audio = activate_audio_on_transition && kind_changed_to_audible;
    let Some(intent) = snap.to_workspace_stage_update(tab_id, activate_audio) else {
        return;
    };
    // Deduplicate the actual workspace projection, including EOF's explicit zero.
    let WorkspaceIntent::UpdateMediaStageState {
        tab_id,
        binding: Some(binding),
        position_ms,
        is_playing,
        position_is_explicit,
        restore_pending,
        ..
    } = &intent
    else {
        return;
    };
    let next_sig = SyncedStageSignature {
        tab_id: tab_id.clone(),
        binding: binding.clone(),
        is_playing: *is_playing,
        position_ms: *position_ms,
        restore_pending: *restore_pending,
        position_is_explicit: *position_is_explicit,
    };
    if last_synced.as_ref() != Some(&next_sig) && workspace.session.dispatch(intent).await.is_ok() {
        *last_synced = Some(next_sig);
    }
}

type AdjacentTaskSlot = Arc<Mutex<Option<TaskHandle<Result<(), LibraryError>>>>>;

#[derive(uniffi::Object)]
pub struct TroveUiMediaStage {
    adjacent: Arc<Mutex<adjacent::Slot>>,
    adjacent_task: AdjacentTaskSlot,
    session: Arc<UiSession<MediaStageSession>>,
    active_media: ActiveStageMedia,
    core_library: Arc<Library>,
    coordinator: Arc<AppCoordinator>,
    sequence_page_limit: Arc<AtomicU32>,
    workspace_binding: WorkspaceStageBindingSlot,
    workspace_notify: Arc<Notify>,
    bridge_cancel: CancellationToken,
    bridge_task: Arc<Mutex<Option<TaskHandle<()>>>>,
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
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: MediaStageIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    /// Arm a pending restored pause position before or immediately after opening a restored
    /// media pane so transient `0` observations cannot overwrite the saved position.
    pub async fn arm_restore_position(
        &self,
        position_ms: u64,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session
            .dispatch(MediaStageIntent::ArmRestorePosition { position_ms })
            .await
    }

    /// Confirm that actual playback has reached/settled at the restored target position for
    /// `media_generation`, disarming the transient-zero restore guard cleanly.
    pub async fn restore_position_settled(
        &self,
        media_generation: u64,
        position_ms: u64,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session
            .dispatch(MediaStageIntent::RestorePositionSettled {
                media_generation,
                position_ms,
            })
            .await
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
    /// `AwaitBackendClose`) as a deterministic JSON array of `{"session_id": string, "generation": u64, "task_id": u64, "work": ...}`.
    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_work_json()
    }

    /// Deliver a platform host acknowledgement (`MediaStageReply::AudioStopped`,
    /// `SurfacesReleased`, `BackendClosed`, etc.) for a `task_id` emitted in `pending_work` / `facts()`.
    pub async fn complete_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<UiWorkResult, UiFfiError> {
        let reply: MediaStageReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive(task, reply).await
    }

    pub async fn reconcile_work(&self) -> Result<UiWorkState, UiFfiError> {
        self.session.reconcile().await
    }
    pub fn work_disposition(&self, task: UiTaskRef) -> Result<UiWorkDisposition, UiFfiError> {
        self.session.disposition(task)
    }
    pub fn acknowledge_work(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        self.session.acknowledge(task)
    }

    /// Drive the strict multi-phase close drain (`DrainingReads -> StoppingAudio ->
    /// ReleasingSurfaces -> AwaitingBackendAck -> AwaitingRustClose -> Closed`) idempotently.
    ///
    /// Platform-owned phases wait for real host acknowledgements via `complete_work_json`.
    /// If the host fails to acknowledge before `MEDIA_STAGE_CLOSE_TIMEOUT`, surfaces an
    /// explicit non-clean result and hands deferred cleanup to the original media owner.
    pub async fn close(&self) -> UiCloseReport {
        let adjacent = self.adjacent.clone();
        let adjacent_task = self.adjacent_task.clone();
        let session = self.session.clone();
        let bridge_cancel = self.bridge_cancel.clone();
        let bridge_task = self.bridge_task.clone();
        let active_media = self.active_media.clone();
        self.session
            .close_once(async move {
                adjacent.lock().unwrap().seal();
                let adjacent_handle = adjacent_task
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .take();
                bridge_cancel.cancel();
                let bridge = bridge_task
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .take();
                if let Some(handle) = bridge {
                    handle.cancel();
                    let _ = handle.wait().await;
                }
                let mut errors = Vec::new();
                let rx = session.subscribe_views();
                let current_phase = session
                    .current_view()
                    .ok()
                    .map(|v| v.close_phase);
                if matches!(current_phase, Some(MediaStageClosePhase::Idle)) {
                    let _ = session.cleanup(MediaStageIntent::Close).await;
                }
                if !matches!(current_phase, Some(MediaStageClosePhase::Closed { .. })) {
                    let wait = session.wait_view_until(rx, |v| {
                        matches!(v.close_phase, MediaStageClosePhase::Closed { .. })
                    });
                    if weft_core::timeout(MEDIA_STAGE_CLOSE_TIMEOUT, wait)
                        .await
                        .is_err()
                    {
                        let stuck = session
                            .current_view()
                            .ok()
                            .map(|v| format!("{:?}", v.close_phase))
                            .unwrap_or_else(|| "unknown".into());
                        errors.push(format!(
                            "media stage close timed out awaiting host acknowledgements in phase {stuck}"
                        ));
                    }
                }
                let mut skipped_rust_reader_close = true;
                if let Ok(view) = session.current_view()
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
                let leftover = active_media
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .take();
                if let Some((_, media)) = leftover {
                    if skipped_rust_reader_close {
                        media.begin_close();
                        errors.push("reader cleanup remains owned by the media session until native backend release".into());
                    } else if let Err(err) = media.close().await {
                        errors.push(err.to_string());
                    }
                }
                if let Some(task) = adjacent_handle {
                    match task.wait().await {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => errors.push(error.to_string()),
                        Err(_) => errors.push("adjacent image worker failed".into()),
                    }
                }
                let shutdown = session.shutdown().await;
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
        self.adjacent.lock().unwrap().seal();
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
    #[serde(with = "trove_ui::u64_decimal_serde")]
    media_generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_target: Option<&'a MediaOpenTarget>,
    group_index: Option<usize>,
    member_index: Option<usize>,
    playback_state: &'a PlaybackState,
    playback_intent: PlaybackIntent,
    position_ms: u64,
    target_position_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    restore_pending_position_ms: Option<u64>,
    position_is_explicit: bool,
    #[serde(with = "trove_ui::u64_decimal_serde")]
    explicit_seek_epoch: u64,
    first_frame_rendered: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
    volume: f32,
    user_muted: bool,
    audio_owner: bool,
    effective_muted: bool,
    #[serde(with = "trove_ui::u64_decimal_serde::option")]
    last_rendered_frame_generation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    boundary_notice: Option<BoundaryNotice>,
    has_prev_page: bool,
    has_next_page: bool,
    loading_boundary: bool,
    close_phase: &'a MediaStageClosePhase,
    #[serde(
        with = "trove_ui::u64_decimal_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    active_media_generation: Option<u64>,
    pending_work: Vec<PendingWorkDirective<&'a MediaStageWork>>,
}

fn serialize_media_stage_snapshot(
    view: &MediaStageSnapshot,
    pending_work: Directives<'_, MediaStageWork>,
) -> Result<String, serde_json::Error> {
    let directives = pending_work.items();
    let json_view = JsonMediaStageSnapshot {
        pane_id: &view.pane_id,
        media_generation: view.media_generation,
        current_target: view.current_target.as_ref(),
        group_index: view.group_index,
        member_index: view.member_index,
        playback_state: &view.playback_state,
        playback_intent: view.playback_intent,
        position_ms: view.position_ms,
        target_position_ms: view.target_position_ms,
        restore_pending_position_ms: view.restore_pending_position_ms,
        position_is_explicit: view.position_is_explicit,
        explicit_seek_epoch: view.explicit_seek_epoch,
        first_frame_rendered: view.first_frame_rendered,
        duration_ms: view.duration_ms,
        volume: view.volume,
        user_muted: view.user_muted,
        audio_owner: view.audio_owner,
        effective_muted: view.effective_muted,
        last_rendered_frame_generation: view.last_rendered_frame_generation,
        boundary_notice: view.boundary_notice,
        has_prev_page: view.has_prev_page,
        has_next_page: view.has_next_page,
        loading_boundary: view.loading_boundary,
        close_phase: &view.close_phase,
        active_media_generation: view.active_media_generation,
        pending_work: directives,
    };
    serde_json::to_string(&json_view)
}

// ============================================================================
// TroveUiThumbnails
// ============================================================================

#[derive(uniffi::Object)]
pub struct TroveUiThumbnails {
    session: UiSession<ThumbnailWindowSession>,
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
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ThumbnailIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.session.dispatch(intent).await
    }

    /// Return all unacknowledged host-owned thumbnail directives (`DecodeThumbnail`,
    /// `ReleaseLease`, `EvictCacheEntry`) as a deterministic JSON array of
    /// `{"session_id": string, "generation": u64, "task_id": u64, "work": ...}` so late subscribers or lagged fact consumers never lose work.
    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_work_json()
    }

    /// Deliver an asynchronous host completion (`ThumbnailReply::Decoded`, `DecodeFailed`,
    /// `LeaseReleased`, or `CacheEvicted`) for a `task_id` emitted in `pending_work` / `facts()`.
    pub async fn complete_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<UiWorkResult, UiFfiError> {
        let reply: ThumbnailReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive(task, reply).await
    }

    pub async fn reconcile_work(&self) -> Result<UiWorkState, UiFfiError> {
        self.session.reconcile().await
    }
    pub fn work_disposition(&self, task: UiTaskRef) -> Result<UiWorkDisposition, UiFfiError> {
        self.session.disposition(task)
    }
    pub fn acknowledge_work(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        self.session.acknowledge(task)
    }
    /// R3 batch receipt acknowledgement: acknowledges multiple thumbnail receipts in one lock.
    pub fn acknowledge_work_batch(&self, tasks: Vec<UiTaskRef>) -> Result<u32, UiFfiError> {
        self.session.acknowledge_batch(&tasks)
    }
    /// R3 tiered completion: auto-acknowledges `DecodeThumbnail` in one round-trip while
    /// preserving two-phase receipts for `ReleaseLease` / `EvictCacheEntry`.
    pub async fn complete_and_acknowledge_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<UiWorkResult, UiFfiError> {
        let reply: ThumbnailReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive_and_acknowledge(task, reply).await
    }
    /// R3 read-only redacted metadata snapshot for pending thumbnail work.
    pub fn pending_meta_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_meta_json()
    }
    /// R3 decoupled incremental stream of thumbnail pending-work updates.
    pub fn pending_updates_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        self.session.pending_updates_json()
    }

    pub async fn close(&self) -> UiCloseReport {
        let session = self.session.clone();
        self.session
            .close_once(async move {
                let mut errors = Vec::new();
                if let Err(error) = session.cleanup(ThumbnailIntent::Close).await {
                    errors.push(format!("thumbnail close was not admitted: {error}"));
                }
                if weft_core::timeout(
                    MEDIA_STAGE_CLOSE_TIMEOUT,
                    session.wait_until_no_pending_work(session.subscribe_views(), |_| true),
                )
                .await
                .is_err()
                {
                    errors.push("thumbnail retirement timed out".into());
                }
                let report = session.shutdown().await;
                errors.extend(report.errors);
                UiCloseReport {
                    clean: errors.is_empty(),
                    errors,
                }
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
    #[serde(with = "trove_ui::u64_decimal_serde")]
    generation: u64,
    budget: &'a ResourceBudget,
    active_players: usize,
    visible_keys: &'a [ThumbnailKey],
    prefetch_keys: &'a [ThumbnailKey],
    #[serde(skip_serializing_if = "Vec::is_empty")]
    active_pane_ids: &'a Vec<String>,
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
    pending_work: Directives<'_, ThumbnailWork>,
) -> Result<String, serde_json::Error> {
    let directives = pending_work.items();
    let json_view = JsonThumbnailWindowSnapshot {
        viewport_id: &view.viewport_id,
        generation: view.generation,
        budget: &view.budget,
        active_players: view.active_players,
        visible_keys: &view.visible_keys,
        prefetch_keys: &view.prefetch_keys,
        active_pane_ids: &view.active_pane_ids,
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
    session: UiSession<ConnectionSession>,
    coordinator: Arc<AppCoordinator>,
}

impl TroveUiConnection {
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
        self.session.dispatch(intent).await?;
        let after = self.session.current_view()?;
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
            self.coordinator
                .record_confirmed_commits(Some(self as *const Self as usize), &confirmed_now, &wm)
                .await;
        }
        Ok(confirmed_now
            .into_iter()
            .filter(|id| !already_confirmed.contains(id.as_str()))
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
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let mut intent: ConnectionIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        if let ConnectionIntent::UpdateCapabilities { capabilities } = &mut intent {
            let ceiling = self.coordinator.capabilities();
            capabilities.local_library = capabilities.local_library && ceiling.local_library;
            capabilities.local_management =
                capabilities.local_management && ceiling.local_management;
            capabilities.remote_media = capabilities.remote_media && ceiling.remote_media;
            capabilities.remote_management =
                capabilities.remote_management && ceiling.remote_management;
        }
        let confirm_info = match &intent {
            ConnectionIntent::RecordLocalWrite {
                commit_id,
                local_version,
                remote_sync_configured,
            } => {
                self.coordinator.record_tracked_commit(
                    commit_id.clone(),
                    local_version.clone(),
                    *remote_sync_configured,
                );
                None
            }
            ConnectionIntent::ConfirmRemoteWatermark {
                commit_ids,
                watermark,
            } => Some((commit_ids.clone(), watermark.clone())),
            _ => None,
        };
        let envelope = self.session.dispatch(intent).await?;
        if let Some((candidate_ids, watermark)) = confirm_info
            && let Ok(after) = self.session.current_view()
        {
            let confirmed_ids: Vec<String> = candidate_ids
                .into_iter()
                .filter(|id| {
                    after.sync_commits.get(id).is_some_and(|rec| {
                        matches!(rec.state, SyncCommitState::RemoteConfirmed { .. })
                    })
                })
                .collect();
            if !confirmed_ids.is_empty() {
                self.coordinator
                    .record_confirmed_commits(
                        Some(self as *const Self as usize),
                        &confirmed_ids,
                        &watermark,
                    )
                    .await;
            }
        }
        Ok(envelope)
    }

    /// Query this library's live CRDT sync watermark snapshot JSON (`node_id`, `workspace_id`,
    /// `epoch`, `change_head`, `applied_version`, `watermark_token`).
    pub async fn local_sync_watermark_json(&self) -> Result<String, UiFfiError> {
        self.coordinator.verify_library_pairing_ffi().await?;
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
        let remote_sync =
            remote_sync_configured.unwrap_or_else(|| self.coordinator.is_remote_sync_configured());
        self.coordinator.record_tracked_commit(
            commit_id.clone(),
            local_version.clone(),
            remote_sync,
        );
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
    pub async fn check_commit_settled_json(
        &self,
        command_id: String,
    ) -> Result<String, UiFfiError> {
        if command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("command_id must be non-empty"));
        }
        self.coordinator.verify_library_pairing_ffi().await?;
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
                    .map(|entry| entry.local_version.clone())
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
        self.coordinator.verify_library_pairing_ffi().await?;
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
        self.coordinator.verify_library_pairing_ffi().await?;
        let (remote_node_id, remote_library, remote_core) = {
            let state = self
                .coordinator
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
            .coordinator
            .library
            .same_backing_target(&remote_library)
        {
            return Err(UiFfiError::FailedPrecondition {
                message: "cannot self-confirm sync watermarks against the same backing library"
                    .into(),
            });
        }
        remote_library.verify_pairing_live().await?;
        let before = self.session.current_view()?;
        let Some(intent) = query_remote_watermark_confirmation(
            &self.coordinator.core_library,
            &self.coordinator.node_id,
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
        if self
            .coordinator
            .library
            .same_backing_target(&remote_library)
        {
            return Err(UiFfiError::FailedPrecondition {
                message: "cannot self-confirm sync watermarks against the same backing library"
                    .into(),
            });
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        remote_library.verify_pairing_live().await?;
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
        let session = self.session.clone();
        self.session
            .close_once(async move {
                let _ = session.cleanup(ConnectionIntent::Close).await;
                session.shutdown().await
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

fn activity_host_generation(work: &ActivityWork) -> Option<u64> {
    match work {
        ActivityWork::CheckLocalFileVisibility { .. } => None,
        ActivityWork::StartWatchJobProgress {
            watch_generation, ..
        }
        | ActivityWork::StopWatchJobProgress {
            watch_generation, ..
        } => Some(*watch_generation),
        ActivityWork::ListJobs { .. }
        | ActivityWork::ReadDurableJobState { .. }
        | ActivityWork::ListJobTargets { .. }
        | ActivityWork::PauseJob { .. }
        | ActivityWork::ResumeJob { .. }
        | ActivityWork::CancelJob { .. }
        | ActivityWork::ListJobResults { .. } => Some(1),
    }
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

#[cfg(test)]
#[derive(Serialize)]
struct JsonActivitySnapshot<'a> {
    node_id: &'a str,
    workspace_id: &'a str,
    can_control_jobs: bool,
    jobs: &'a [JobRowState],
    #[serde(skip_serializing_if = "Option::is_none")]
    next_cursor: Option<&'a str>,
    has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_filter: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_filter: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin_filter: Option<&'a str>,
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

#[cfg(test)]
fn serialize_activity_snapshot(
    view: &ActivitySnapshot,
    pending_work: Directives<'_, ActivityWork>,
) -> Result<String, serde_json::Error> {
    let directives = pending_work.items();
    let json_view = JsonActivitySnapshot {
        node_id: &view.node_id,
        workspace_id: &view.workspace_id,
        can_control_jobs: view.can_control_jobs,
        jobs: &view.jobs,
        next_cursor: view.next_cursor.as_deref(),
        has_more: view.has_more,
        status_filter: view.status_filter.as_deref(),
        provider_filter: view.provider_filter.as_deref(),
        origin_filter: view.origin_filter.as_deref(),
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
    session: UiSession<ActivitySession>,
    coordinator: Arc<AppCoordinator>,
    bound_node_id: String,
    bound_authority: Mutex<Option<(ManagementScope, u64)>>,
    requested_can_control: Mutex<Option<bool>>,
    can_control: AtomicBool,
    revoked_by_retarget: AtomicBool,
    closed_flag: AtomicBool,
}

impl TroveUiActivity {
    fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::Acquire)
    }

    fn can_control_jobs_now(&self) -> bool {
        if self.is_closed()
            || self.revoked_by_retarget.load(Ordering::Acquire)
            || !self.can_control.load(Ordering::Acquire)
        {
            return false;
        }
        let requested = *self
            .requested_can_control
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if requested == Some(false) {
            return false;
        }
        let bound = self
            .bound_authority
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let Some((bound_scope, bound_epoch)) = *bound else {
            return false;
        };
        let Some((live_scope, live_epoch)) = self.coordinator.authorize_target(&self.bound_node_id)
        else {
            return false;
        };
        bound_scope == live_scope && bound_epoch == live_epoch
    }

    async fn sync_live_capabilities_inner(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if self.is_closed() {
            return self.session.snapshot();
        }
        let live_auth = self.coordinator.authorize_target(&self.bound_node_id);
        let retargeted_away = self
            .coordinator
            .target_retargeted_away_from(&self.bound_node_id);
        let requested = *self
            .requested_can_control
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let next = {
            let mut bound = self
                .bound_authority
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if self.revoked_by_retarget.load(Ordering::Acquire) {
                false
            } else {
                let scope_changed = match (*bound, live_auth) {
                    (Some((prev_scope, _)), Some((next_scope, _))) => prev_scope != next_scope,
                    _ => false,
                };
                if bound.is_some() && (retargeted_away || scope_changed) {
                    self.revoked_by_retarget.store(true, Ordering::Release);
                    *bound = None;
                    false
                } else {
                    let allowed = requested
                        .map(|req| req && live_auth.is_some())
                        .unwrap_or(live_auth.is_some());
                    if allowed {
                        *bound = live_auth;
                    } else if live_auth.is_none() {
                        *bound = None;
                    }
                    allowed
                }
            }
        };
        self.can_control.store(next, Ordering::Release);
        self.session
            .dispatch(ActivityIntent::SetManagementCapabilities {
                can_control_jobs: next,
            })
            .await
    }

    async fn sync_live_capabilities(&self) {
        let _ = self.sync_live_capabilities_inner().await;
    }

    fn require_job_control(&self) -> Result<(), UiFfiError> {
        if !self.can_control_jobs_now() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "activity job control on node '{}' requires matching management authorization and writable app state",
                    self.bound_node_id
                ),
            });
        }
        Ok(())
    }
}

#[uniffi::export]
impl TroveUiActivity {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    /// Each reader owns an independent revision. A skipped commit always yields a reset.
    pub fn row_updates(&self) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
        self.session.row_updates()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }
    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ActivityIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        if matches!(intent, ActivityIntent::SetNodeId { .. }) {
            return Err(UiFfiError::PermissionDenied {
                message:
                    "retargeting bound activity node_id via SetNodeId is forbidden; open a new session for the target node"
                        .into(),
            });
        }
        if let ActivityIntent::SetManagementCapabilities { can_control_jobs } = intent {
            return self.set_management_capabilities(can_control_jobs).await;
        }
        let is_job_control = matches!(
            intent,
            ActivityIntent::PauseJob { .. }
                | ActivityIntent::ResumeJob { .. }
                | ActivityIntent::CancelJob { .. }
        );
        if is_job_control && let Err(err) = self.require_job_control() {
            self.sync_live_capabilities().await;
            return Err(err);
        }
        let envelope = self.session.dispatch(intent).await?;
        if is_job_control && !self.can_control_jobs_now() {
            self.sync_live_capabilities().await;
            return self.session.snapshot();
        }
        Ok(envelope)
    }

    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_work_json()
    }

    pub async fn complete_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<UiWorkResult, UiFfiError> {
        let reply: ActivityReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive(task, reply).await
    }

    pub async fn reconcile_work(&self) -> Result<UiWorkState, UiFfiError> {
        self.session.reconcile().await
    }
    pub fn work_disposition(&self, task: UiTaskRef) -> Result<UiWorkDisposition, UiFfiError> {
        self.session.disposition(task)
    }
    pub fn acknowledge_work(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        self.session.acknowledge(task)
    }
    /// R3 batch receipt acknowledgement for activity host tasks.
    pub fn acknowledge_work_batch(&self, tasks: Vec<UiTaskRef>) -> Result<u32, UiFfiError> {
        self.session.acknowledge_batch(&tasks)
    }
    /// R3 tiered completion: auto-acknowledges deterministic RPC tasks while preserving
    /// strict two-phase receipts for `StartWatchJobProgress`.
    pub async fn complete_and_acknowledge_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<UiWorkResult, UiFfiError> {
        let reply: ActivityReply =
            serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
        self.session.receive_and_acknowledge(task, reply).await
    }
    /// R3 read-only redacted pending-work metadata snapshot.
    pub fn pending_meta_json(&self) -> Result<String, UiFfiError> {
        self.session.pending_meta_json()
    }
    /// R3 decoupled incremental pending-work update stream.
    pub fn pending_updates_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        self.session.pending_updates_json()
    }

    pub async fn pause_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        if let Err(err) = self.require_job_control() {
            self.sync_live_capabilities().await;
            return Err(err);
        }
        let envelope = self
            .session
            .dispatch(ActivityIntent::PauseJob { run_command_id })
            .await?;
        if !self.can_control_jobs_now() {
            self.sync_live_capabilities().await;
            return self.session.snapshot();
        }
        Ok(envelope)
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
        if let Err(err) = self.require_job_control() {
            self.sync_live_capabilities().await;
            return Err(err);
        }
        let envelope = self
            .session
            .dispatch(ActivityIntent::ResumeJob { run_command_id })
            .await?;
        if !self.can_control_jobs_now() {
            self.sync_live_capabilities().await;
            return self.session.snapshot();
        }
        Ok(envelope)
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
        if let Err(err) = self.require_job_control() {
            self.sync_live_capabilities().await;
            return Err(err);
        }
        let envelope = self
            .session
            .dispatch(ActivityIntent::CancelJob { run_command_id })
            .await?;
        if !self.can_control_jobs_now() {
            self.sync_live_capabilities().await;
            return self.session.snapshot();
        }
        Ok(envelope)
    }

    pub async fn set_management_capabilities(
        &self,
        can_control_jobs: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        *self
            .requested_can_control
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(can_control_jobs);
        self.sync_live_capabilities_inner().await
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

    /// Begin graceful activity close, emitting host-owned `StopWatchJobProgress` directives
    /// into `pending_work_json()` / `facts()` so the host can stop active watch streams and
    /// acknowledge them via `complete_work_json` before calling `close()`.
    pub async fn begin_close(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.closed_flag.store(true, Ordering::Release);
        if self.session.current_view()?.closed {
            return self.session.snapshot();
        }
        self.session.dispatch(ActivityIntent::Close).await
    }

    /// Gracefully and idempotently close this activity session, waiting up to
    /// `ACTIVITY_CLOSE_TIMEOUT` for the host to acknowledge all emitted `StopWatchJobProgress`
    /// directives via `complete_work_json`. Reports `clean: false` with an explicit error if
    /// any host-owned watches remain unacknowledged.
    pub async fn close(&self) -> UiCloseReport {
        self.closed_flag.store(true, Ordering::Release);
        let session = self.session.clone();
        self.session.close_once(async move {

                let mut errors = Vec::new();
                let rx = session.subscribe_views();
                let already_closed = session.current_view().is_ok_and(|v| v.closed);
                if !already_closed {
                    let _ = session.cleanup(ActivityIntent::Close).await;
                }
                let is_stop_watch = |work: &ActivityWork| {
                    matches!(work, ActivityWork::StopWatchJobProgress { .. })
                };
                if session.pending_work_count(is_stop_watch) > 0 {
                    let wait = session.wait_until_no_pending_work(rx, is_stop_watch);
                    if weft_core::timeout(ACTIVITY_CLOSE_TIMEOUT, wait)
                        .await
                        .is_err()
                    {
                        let remaining = session.pending_work_count(is_stop_watch);
                        if remaining > 0 {
                            errors.push(format!(
                                "activity close timed out with {remaining} unacknowledged StopWatchJobProgress directive(s)"
                            ));
                        }
                    }
                }
                let shutdown = session.shutdown().await;
                errors.extend(shutdown.errors);
                UiCloseReport {
                    clean: errors.is_empty(),
                    errors,
                }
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
        self.closed_flag.store(true, Ordering::Release);
        self.session.cancel();
    }
}

// ============================================================================
// Host-driven management work tracker (shared by TroveUiSubscriptions & TroveUiRoutes)
// ============================================================================

/// Trusted portable wall-clock sample in Unix milliseconds (works on both native and wasm32).
fn portable_unix_ms() -> Option<u64> {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
}

/// Sanitize host-supplied error diagnostics via strict allowlisted static diagnostics so
/// raw URLs, credentials, headers, serde dumps, or import payloads NEVER enter snapshots (P0-4).
fn sanitize_subscription_reply(reply: &mut SubscriptionOpsReply) {
    ui_sanitize_subscription_reply(reply);
}

fn sanitize_route_reply(reply: &mut RouteOpsReply) {
    ui_sanitize_route_reply(reply);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum HostWorkState {
    Queued,
    Claimed,
    CancelRequested,
    InFlightIrreversible,
}

#[derive(Clone, Debug, Serialize)]
struct RedactedPendingWorkEntry {
    #[serde(with = "trove_ui::u64_decimal_serde")]
    task_id: u64,
    state: HostWorkState,
    is_write: bool,
    irreversible_once_claimed: bool,
    work: serde_json::Value,
}

#[derive(Serialize)]
struct ClaimedWorkDirective<W> {
    #[serde(with = "trove_ui::u64_decimal_serde")]
    task_id: u64,
    work: W,
}

struct ClassifiedHostWork<M> {
    is_write: bool,
    irreversible_once_claimed: bool,
    work_tag: String,
    summary: serde_json::Value,
    cancel_meta: M,
}

fn parse_redacted_summary(raw: Option<&str>) -> serde_json::Value {
    raw.and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
        .unwrap_or_else(|| serde_json::json!({ "kind": "work" }))
}

struct R3PrivateState<M, E> {
    seen_task_ids: BTreeSet<TaskId>,
    cancel_notified: BTreeSet<TaskId>,
    irreversible_revoked: BTreeSet<TaskId>,
    claimed_meta: BTreeMap<TaskId, (M, E)>,
}

impl<M, E> Default for R3PrivateState<M, E> {
    fn default() -> Self {
        Self {
            seen_task_ids: BTreeSet::new(),
            cancel_notified: BTreeSet::new(),
            irreversible_revoked: BTreeSet::new(),
            claimed_meta: BTreeMap::new(),
        }
    }
}

/// Strictly non-secret observer/drain state layered over R3 `rust-state::Engine`'s
/// private sensitive vault (`Book.vault`), `ClaimAuthority`, `pending_updates()`, and `DrainGate`.
/// NEVER holds any executable payload or raw secret URL/token/import bytes.
struct R3PrivateMeta<M, E> {
    authority: ClaimAuthority,
    state: Mutex<R3PrivateState<M, E>>,
    in_flight_settlements: AtomicUsize,
    settled_notify: Notify,
}

struct R3SettlementGuard<'a, M, E> {
    meta: &'a R3PrivateMeta<M, E>,
}

impl<M, E> Drop for R3SettlementGuard<'_, M, E> {
    fn drop(&mut self) {
        if self
            .meta
            .in_flight_settlements
            .fetch_sub(1, Ordering::AcqRel)
            == 1
        {
            self.meta.settled_notify.notify_waiters();
        }
    }
}

impl<M: Clone, E: Clone> R3PrivateMeta<M, E> {
    fn new(authority: ClaimAuthority) -> Self {
        Self {
            authority,
            state: Mutex::new(R3PrivateState::default()),
            in_flight_settlements: AtomicUsize::new(0),
            settled_notify: Notify::new(),
        }
    }

    fn enter_settlement(&self) -> R3SettlementGuard<'_, M, E> {
        self.in_flight_settlements.fetch_add(1, Ordering::AcqRel);
        R3SettlementGuard { meta: self }
    }

    fn observe_commit(&self, pending: &[PendingMeta], facts: &EventLog<UiFactEvent>) {
        let active_ids: BTreeSet<TaskId> = pending.iter().map(|m| m.task.id).collect();
        let mut to_emit: Vec<UiFactEvent> = Vec::new();
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for meta in pending {
                if state.seen_task_ids.insert(meta.task.id) {
                    let summary = parse_redacted_summary(meta.kind.as_deref());
                    let tag = summary
                        .get("kind")
                        .and_then(|v| v.as_str())
                        .unwrap_or("work");
                    to_emit.push(UiFactEvent {
                        cursor: 0,
                        kind: format!("work.{tag}"),
                        json: serde_json::json!({
                            "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                            "work": summary,
                        })
                        .to_string(),
                    });
                }
                if meta.status == HostWorkStatus::CancelRequested
                    && state.cancel_notified.insert(meta.task.id)
                {
                    to_emit.push(UiFactEvent {
                        cursor: 0,
                        kind: "work.cancel_task".into(),
                        json: serde_json::json!({
                            "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                            "reason": "cancelled",
                        })
                        .to_string(),
                    });
                }
            }
            state.seen_task_ids.retain(|id| active_ids.contains(id));
            state.cancel_notified.retain(|id| active_ids.contains(id));
            state
                .irreversible_revoked
                .retain(|id| active_ids.contains(id));
            state.claimed_meta.retain(|id, _| active_ids.contains(id));
        }
        for ev in to_emit {
            facts.push(ev);
        }
        self.settled_notify.notify_waiters();
    }

    fn redacted_entries(&self, pending: &[PendingMeta]) -> Vec<RedactedPendingWorkEntry> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        pending
            .iter()
            .map(|meta| {
                let ui_state = match meta.status {
                    HostWorkStatus::Queued => HostWorkState::Queued,
                    HostWorkStatus::CancelRequested => HostWorkState::CancelRequested,
                    HostWorkStatus::Claimed => {
                        if state.irreversible_revoked.contains(&meta.task.id) {
                            HostWorkState::InFlightIrreversible
                        } else {
                            HostWorkState::Claimed
                        }
                    }
                };
                RedactedPendingWorkEntry {
                    task_id: meta.task.id,
                    state: ui_state,
                    is_write: meta.privileged,
                    irreversible_once_claimed: meta.irreversible_once_claimed,
                    work: parse_redacted_summary(meta.kind.as_deref()),
                }
            })
            .collect()
    }

    fn record_claimed_meta(&self, id: TaskId, cancel_meta: M, expected: E) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .claimed_meta
            .insert(id, (cancel_meta, expected));
    }

    fn get_claimed_meta(&self, id: TaskId) -> Option<(M, E)> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .claimed_meta
            .get(&id)
            .cloned()
    }

    fn mark_cancel_notified(&self, id: TaskId) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cancel_notified
            .insert(id)
    }

    fn mark_irreversible_revoked(&self, id: TaskId) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .irreversible_revoked
            .insert(id)
    }

    fn clear_task(&self, id: TaskId) {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.seen_task_ids.remove(&id);
            state.cancel_notified.remove(&id);
            state.irreversible_revoked.remove(&id);
            state.claimed_meta.remove(&id);
        }
        self.settled_notify.notify_waiters();
    }

    async fn wait_settled<F: rust_state::RuntimeFeature + 'static>(&self, session: &UiSession<F>)
    where
        F::Fact: Serialize,
        F::Work: Clone + Serialize + SyncOutsideWasm,
        F::Reply: Clone + PartialEq + SyncOutsideWasm,
    {
        loop {
            let notified = self.settled_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let in_flight = self.in_flight_settlements.load(Ordering::Acquire);
            let remaining = session.unacknowledged_cancellations_raw();
            if in_flight == 0 && remaining.is_empty() {
                return;
            }
            notified.await;
        }
    }
}

/// Independently owned R3 drain handle retained in `ChildRegistry` until terminal settlement
/// so dropping a `TroveUiSubscriptions` or `TroveUiRoutes` handle with claimed work
/// CANNOT bypass application close drain, abandon unsettled host tasks, or force-cancel
/// claimed work (P0-1).
struct R3PrivateHostDrain<F, M, E>
where
    F: rust_state::RuntimeFeature + 'static,
    M: Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
    E: Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
{
    label: &'static str,
    session: UiSession<F>,
    r3_meta: Arc<R3PrivateMeta<M, E>>,
    closed_flag: Arc<AtomicBool>,
    handle_dropped: Arc<AtomicBool>,
    terminal: AtomicBool,
    close_intent: fn() -> F::Intent,
}

impl<F, M, E> R3PrivateHostDrain<F, M, E>
where
    F: rust_state::RuntimeFeature + 'static,
    F::Intent: SendOutsideWasm + 'static,
    F::View: Clone + Serialize + SendOutsideWasm + SyncOutsideWasm + 'static,
    F::Fact: Serialize,
    F::Work: Clone + Serialize + SyncOutsideWasm,
    F::Reply: Clone + PartialEq + SyncOutsideWasm,
    M: Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
    E: Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
{
    async fn emit_close_cancellations(&self, is_view_closed: impl FnOnce(&F::View) -> bool) {
        let pending_before = self.session.pending_meta_raw().entries;
        let _ = self.session.begin_close_raw();
        let facts = self.session.fact_sender();
        for meta in &pending_before {
            if self.r3_meta.mark_cancel_notified(meta.task.id) {
                facts.push(UiFactEvent {
                    cursor: 0,
                    kind: "work.cancel_task".into(),
                    json: serde_json::json!({
                        "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                        "reason": "session_closing",
                    })
                    .to_string(),
                });
            }
        }
        let already_closed = self
            .session
            .current_view()
            .is_ok_and(|v| is_view_closed(&v));
        if !already_closed {
            let _ = self.session.cleanup((self.close_intent)()).await;
        }
        let _ = self.session.republish_snapshot().await;
    }

    fn acknowledge_retained_task(&self, expected_domain: &str, domain: &str, task_id: u64) -> bool {
        if domain != expected_domain {
            return false;
        }
        let task = TaskRef {
            session: self.session.owner_id(),
            generation: 1,
            id: task_id,
        };
        if self.session.acknowledge_cancelled_raw(task) {
            self.r3_meta.clear_task(task_id);
            true
        } else {
            false
        }
    }

    fn unsettled_tasks(&self) -> Vec<(String, u64)> {
        self.session
            .unacknowledged_cancellations_raw()
            .into_iter()
            .map(|t| (self.label.to_owned(), t.id))
            .collect()
    }

    async fn close_with(&self, is_view_closed: fn(&F::View) -> bool) -> UiCloseReport {
        self.closed_flag.store(true, Ordering::Release);
        self.emit_close_cancellations(is_view_closed).await;

        // P0-1: NEVER call `force_cancel_raw()`! Wait up to `MANAGEMENT_OPS_CLOSE_TIMEOUT`
        // for every claimed host task to settle via `complete_work_json`,
        // `acknowledge_task_cancelled`, or `TroveUiApp::acknowledge_retained_management_cancellation`.
        // If claimed tasks remain unsettled after timeout, leave `terminal == false` so
        // `ChildRegistry` keeps the acknowledgement endpoint alive and return a non-clean report!
        if !self.session.unacknowledged_cancellations_raw().is_empty()
            || self.r3_meta.in_flight_settlements.load(Ordering::Acquire) > 0
        {
            let _ = weft_core::timeout(
                MANAGEMENT_OPS_CLOSE_TIMEOUT,
                self.r3_meta.wait_settled(&self.session),
            )
            .await;
            let remaining: Vec<TaskId> = self
                .session
                .unacknowledged_cancellations_raw()
                .into_iter()
                .map(|t| t.id)
                .collect();
            if !remaining.is_empty()
                || self.r3_meta.in_flight_settlements.load(Ordering::Acquire) > 0
            {
                let label = self.label;
                let reason = if self.handle_dropped.load(Ordering::Acquire) {
                    format!(
                        "{label} handle dropped with {} unsettled claimed host task(s): {:?}",
                        remaining.len(),
                        remaining
                    )
                } else {
                    format!(
                        "{label} close timed out with {} unsettled claimed host task(s): {:?}",
                        remaining.len(),
                        remaining
                    )
                };
                return UiCloseReport {
                    clean: false,
                    errors: vec![reason],
                };
            }
        }

        let session = self.session.clone();
        let closed_flag = self.closed_flag.clone();
        let report = self
            .session
            .close_once(async move {
                closed_flag.store(true, Ordering::Release);
                let mut errors = Vec::new();
                let close_handle = session.begin_close_raw();
                let report = close_handle.wait().await;
                if let Some(fault) = report.first_failure {
                    errors.push(format!("executor input failed: {:?}", fault.failure));
                }
                if let Err(e) = report.outcome {
                    errors.push(e.to_string());
                }
                for (n, kind) in [
                    (report.outstanding, "outstanding work"),
                    (report.draining, "draining work"),
                    (report.unacknowledged, "unacknowledged receipts"),
                ] {
                    if n != 0 {
                        errors.push(format!("{n} {kind}"));
                    }
                }
                UiCloseReport {
                    clean: errors.is_empty(),
                    errors,
                }
            })
            .await;
        self.terminal.store(true, Ordering::Release);
        report
    }

    fn on_handle_drop(&self) {
        self.closed_flag.store(true, Ordering::Release);
        self.handle_dropped.store(true, Ordering::Release);
        let pending_before = self.session.pending_meta_raw().entries;
        let _ = self.session.begin_close_raw();
        let facts = self.session.fact_sender();
        for meta in &pending_before {
            if self.r3_meta.mark_cancel_notified(meta.task.id) {
                facts.push(UiFactEvent {
                    cursor: 0,
                    kind: "work.cancel_task".into(),
                    json: serde_json::json!({
                        "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                        "reason": "session_dropped",
                    })
                    .to_string(),
                });
            }
        }
        self.r3_meta.settled_notify.notify_waiters();
    }
}

impl ClosableSession
    for R3PrivateHostDrain<SubscriptionOps, SubscriptionCancelMeta, SubscriptionOpsExpected>
{
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close_with(|v| v.closed))
    }
}

impl RetainedDrain
    for R3PrivateHostDrain<SubscriptionOps, SubscriptionCancelMeta, SubscriptionOpsExpected>
{
    fn is_terminal(&self) -> bool {
        self.terminal.load(Ordering::Acquire)
    }

    fn acknowledge_cancelled_task(&self, domain: &str, task_id: u64) -> Result<bool, UiFfiError> {
        Ok(self.acknowledge_retained_task("subscriptions", domain, task_id))
    }

    fn unsettled_claimed_summary(&self) -> Vec<(String, u64)> {
        self.unsettled_tasks()
    }
}

impl ClosableSession for R3PrivateHostDrain<RouteOps, RouteCancelMeta, RouteOpsExpected> {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close_with(|v| v.closed))
    }
}

impl RetainedDrain for R3PrivateHostDrain<RouteOps, RouteCancelMeta, RouteOpsExpected> {
    fn is_terminal(&self) -> bool {
        self.terminal.load(Ordering::Acquire)
    }

    fn acknowledge_cancelled_task(&self, domain: &str, task_id: u64) -> Result<bool, UiFfiError> {
        Ok(self.acknowledge_retained_task("routes", domain, task_id))
    }

    fn unsettled_claimed_summary(&self) -> Vec<(String, u64)> {
        self.unsettled_tasks()
    }
}

// ============================================================================
// TroveUiSubscriptions (portable across native and wasm32)
// ============================================================================

#[derive(Clone)]
enum SubscriptionCancelMeta {
    RunNow {
        subscription_id: String,
        request_id: String,
    },
    ApplyPaidSync {
        command_id: String,
        provider_id: String,
    },
    Provider {
        provider_id: Option<String>,
    },
}

impl SubscriptionCancelMeta {
    fn into_failed_reply(self, error: UiError) -> SubscriptionOpsReply {
        match self {
            Self::RunNow {
                subscription_id,
                request_id,
            } => SubscriptionOpsReply::RunNowFailed {
                subscription_id,
                request_id,
                error,
            },
            Self::ApplyPaidSync {
                command_id,
                provider_id,
            } => SubscriptionOpsReply::PaidSyncApplyFailed {
                command_id,
                provider_id,
                error,
            },
            Self::Provider { provider_id } => SubscriptionOpsReply::Failed { provider_id, error },
        }
    }
}

fn validate_subscription_reply(
    expected: &SubscriptionOpsExpected,
    reply: &SubscriptionOpsReply,
    bound_node_id: &str,
) -> bool {
    use SubscriptionOpsExpected as E;
    use SubscriptionOpsReply as R;
    match (expected, reply) {
        (E::Groups, R::ProviderGroupsLoaded { .. }) => true,
        (
            E::GroupPage(p, more),
            R::GroupPageLoaded {
                provider_id,
                append,
                ..
            },
        ) => p == provider_id && more == append,
        (E::Create(provider), R::SubscriptionUpserted { entry }) => {
            entry.draft.source_provider == *provider
        }
        (E::Update(s), R::SubscriptionUpserted { entry }) => entry.subscription_id == *s,
        (
            E::Run(s, r),
            R::RunNowReceipt {
                subscription_id,
                state,
            },
        ) => s == subscription_id && state.request_id() == r,
        (
            E::Run(s, r),
            R::RunNowUnknown {
                subscription_id,
                request_id,
            }
            | R::RunNowFailed {
                subscription_id,
                request_id,
                ..
            },
        ) => s == subscription_id && r == request_id,
        (
            E::Preview {
                workspace,
                provider,
                account,
            },
            R::PaidSyncPreviewLoaded { preview, .. },
        ) => {
            preview.workspace_id == *workspace
                && preview.node_id == bound_node_id
                && preview.provider == *provider
                && preview.account_id == *account
        }
        (
            E::Apply {
                command,
                preview,
                expires_at_ms: deadline,
                rule_version: version,
                ..
            },
            R::PaidSyncExpiredBeforeSend {
                command_id,
                preview_id,
                expires_at_ms,
                rule_version,
                sampled_unix_ms,
            },
        ) => {
            command == command_id
                && preview == preview_id
                && deadline == expires_at_ms
                && version == rule_version
                && sampled_unix_ms.is_none_or(|now| now >= *deadline)
        }
        (
            E::Apply {
                command,
                preview,
                pause_missing,
                complete,
                ..
            },
            R::PaidSyncApplied { receipt },
        ) => {
            receipt.command_id == *command
                && receipt.preview_id == *preview
                && receipt.pause_missing == *pause_missing
                && receipt.complete == *complete
        }
        (
            E::Apply {
                command, provider, ..
            },
            R::PaidSyncApplyFailed {
                command_id,
                provider_id,
                ..
            },
        ) => command == command_id && provider == provider_id,
        (
            E::Runs(s),
            R::SubscriptionRunsLoaded {
                subscription_id, ..
            },
        )
        | (
            E::Stats(s, _),
            R::SubscriptionStatsRefreshed {
                subscription_id, ..
            },
        ) => s == subscription_id,
        (
            E::Create(p) | E::GroupPage(p, _) | E::Preview { provider: p, .. } | E::Stats(_, p),
            R::Failed {
                provider_id: Some(provider_id),
                ..
            },
        ) => p == provider_id,
        (
            E::Groups | E::Update(_) | E::Runs(_),
            R::Failed {
                provider_id: None, ..
            },
        ) => true,
        _ => false,
    }
}

/// Allowlisted metadata summary for `SubscriptionOpsWork` exposed in observable
/// snapshots and `facts()`. NEVER serializes executable drafts, configs, or credentials.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RedactedSubscriptionOpsWork<'a> {
    ListProviderGroups {
        node_id: &'a str,
        workspace_id: &'a str,
    },
    ListGroupSubscriptions {
        node_id: &'a str,
        workspace_id: &'a str,
        provider_id: &'a str,
        after: &'a str,
        limit: u32,
    },
    EnsureSubscription {
        command_id: &'a str,
        workspace_id: &'a str,
        provider_id: &'a str,
        draft_redacted: bool,
    },
    UpdateSubscription {
        command_id: &'a str,
        workspace_id: &'a str,
        subscription_id: &'a str,
        expected_revision: u64,
        config_redacted: bool,
    },
    SetSubscriptionEnabled {
        command_id: &'a str,
        workspace_id: &'a str,
        subscription_id: &'a str,
        enabled: bool,
        clear_credential_pause: bool,
    },
    RunSubscriptionNow {
        request_id: &'a str,
        workspace_id: &'a str,
        subscription_id: &'a str,
        expected_revision: u64,
        defer: bool,
        query: bool,
        cancel: bool,
    },
    PreviewPaidSync {
        workspace_id: &'a str,
        provider_id: &'a str,
        account_id: &'a str,
        route: &'a RouteChoiceValue,
    },
    ApplyPaidSync {
        expires_at_ms: u64,
        command_id: &'a str,
        preview_id: &'a str,
        node_id: &'a str,
        workspace_id: &'a str,
        provider: &'a str,
        account_id: &'a str,
        batch_id: &'a str,
        rule_version: u64,
        pause_missing: bool,
        expect_complete: bool,
    },
    ListSubscriptionRuns {
        workspace_id: &'a str,
        subscription_id: &'a str,
    },
    RefreshSubscriptionStats {
        node_id: &'a str,
        workspace_id: &'a str,
        provider_id: &'a str,
        subscription_id: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        target_run_command_id: Option<&'a str>,
        attempt: u32,
    },
}

fn redact_subscription_work(work: &SubscriptionOpsWork) -> RedactedSubscriptionOpsWork<'_> {
    match work {
        SubscriptionOpsWork::ListProviderGroups {
            node_id,
            workspace_id,
        } => RedactedSubscriptionOpsWork::ListProviderGroups {
            node_id,
            workspace_id,
        },
        SubscriptionOpsWork::ListGroupSubscriptions {
            node_id,
            workspace_id,
            provider_id,
            after,
            limit,
        } => RedactedSubscriptionOpsWork::ListGroupSubscriptions {
            node_id,
            workspace_id,
            provider_id,
            after,
            limit: *limit,
        },
        SubscriptionOpsWork::EnsureSubscription {
            command_id,
            workspace_id,
            draft,
        } => RedactedSubscriptionOpsWork::EnsureSubscription {
            command_id,
            workspace_id,
            provider_id: &draft.source_provider,
            draft_redacted: true,
        },
        SubscriptionOpsWork::UpdateSubscription {
            command_id,
            workspace_id,
            subscription_id,
            expected_revision,
            ..
        } => RedactedSubscriptionOpsWork::UpdateSubscription {
            command_id,
            workspace_id,
            subscription_id,
            expected_revision: *expected_revision,
            config_redacted: true,
        },
        SubscriptionOpsWork::SetSubscriptionEnabled {
            command_id,
            workspace_id,
            subscription_id,
            enabled,
            clear_credential_pause,
        } => RedactedSubscriptionOpsWork::SetSubscriptionEnabled {
            command_id,
            workspace_id,
            subscription_id,
            enabled: *enabled,
            clear_credential_pause: *clear_credential_pause,
        },
        SubscriptionOpsWork::RunSubscriptionNow {
            request_id,
            workspace_id,
            subscription_id,
            expected_revision,
            defer,
            query,
            cancel,
        } => RedactedSubscriptionOpsWork::RunSubscriptionNow {
            request_id,
            workspace_id,
            subscription_id,
            expected_revision: *expected_revision,
            defer: *defer,
            query: *query,
            cancel: *cancel,
        },
        SubscriptionOpsWork::PreviewPaidSync {
            workspace_id,
            provider_id,
            account_id,
            route,
        } => RedactedSubscriptionOpsWork::PreviewPaidSync {
            workspace_id,
            provider_id,
            account_id,
            route,
        },
        SubscriptionOpsWork::ApplyPaidSync {
            expires_at_ms,
            command_id,
            preview_id,
            node_id,
            workspace_id,
            provider,
            account_id,
            batch_id,
            rule_version,
            pause_missing,
            expect_complete,
        } => RedactedSubscriptionOpsWork::ApplyPaidSync {
            expires_at_ms: *expires_at_ms,
            command_id,
            preview_id,
            node_id,
            workspace_id,
            provider,
            account_id,
            batch_id,
            rule_version: *rule_version,
            pause_missing: *pause_missing,
            expect_complete: *expect_complete,
        },
        SubscriptionOpsWork::ListSubscriptionRuns {
            workspace_id,
            subscription_id,
        } => RedactedSubscriptionOpsWork::ListSubscriptionRuns {
            workspace_id,
            subscription_id,
        },
        SubscriptionOpsWork::RefreshSubscriptionStats {
            node_id,
            workspace_id,
            provider_id,
            subscription_id,
            target_run_command_id,
            attempt,
        } => RedactedSubscriptionOpsWork::RefreshSubscriptionStats {
            node_id,
            workspace_id,
            provider_id,
            subscription_id,
            target_run_command_id: target_run_command_id.as_deref(),
            attempt: *attempt,
        },
    }
}

fn classify_subscription_work(
    work: &SubscriptionOpsWork,
) -> ClassifiedHostWork<SubscriptionCancelMeta> {
    let redacted = redact_subscription_work(work);
    let summary = serde_json::to_value(&redacted).unwrap_or(serde_json::Value::Null);
    let work_tag = summary
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("work")
        .to_owned();
    let (is_write, irreversible_once_claimed, cancel_meta) = match work {
        SubscriptionOpsWork::ListProviderGroups { .. }
        | SubscriptionOpsWork::ListSubscriptionRuns { .. } => (
            false,
            false,
            SubscriptionCancelMeta::Provider { provider_id: None },
        ),
        SubscriptionOpsWork::ListGroupSubscriptions { provider_id, .. }
        | SubscriptionOpsWork::RefreshSubscriptionStats { provider_id, .. } => (
            false,
            false,
            SubscriptionCancelMeta::Provider {
                provider_id: Some(provider_id.clone()),
            },
        ),
        SubscriptionOpsWork::PreviewPaidSync { provider_id, .. } => (
            true,
            false,
            SubscriptionCancelMeta::Provider {
                provider_id: Some(provider_id.clone()),
            },
        ),
        SubscriptionOpsWork::EnsureSubscription { draft, .. } => (
            true,
            true,
            SubscriptionCancelMeta::Provider {
                provider_id: Some(draft.source_provider.clone()),
            },
        ),
        SubscriptionOpsWork::UpdateSubscription { .. }
        | SubscriptionOpsWork::SetSubscriptionEnabled { .. } => (
            true,
            true,
            SubscriptionCancelMeta::Provider { provider_id: None },
        ),
        SubscriptionOpsWork::RunSubscriptionNow {
            request_id,
            subscription_id,
            query,
            cancel,
            ..
        } => {
            let is_write = !*query || *cancel;
            (
                is_write,
                is_write,
                SubscriptionCancelMeta::RunNow {
                    subscription_id: subscription_id.clone(),
                    request_id: request_id.clone(),
                },
            )
        }
        SubscriptionOpsWork::ApplyPaidSync {
            command_id,
            provider,
            ..
        } => (
            true,
            true,
            SubscriptionCancelMeta::ApplyPaidSync {
                command_id: command_id.clone(),
                provider_id: provider.clone(),
            },
        ),
    };
    ClassifiedHostWork {
        is_write,
        irreversible_once_claimed,
        work_tag,
        summary,
        cancel_meta,
    }
}

fn is_mutating_subscription_intent(intent: &SubscriptionOpsIntent) -> bool {
    matches!(
        intent,
        SubscriptionOpsIntent::CreateSubscription { .. }
            | SubscriptionOpsIntent::EditSubscriptionDraft { .. }
            | SubscriptionOpsIntent::UpdateSubscription { .. }
            | SubscriptionOpsIntent::ToggleEnabled { .. }
            | SubscriptionOpsIntent::RunNow { .. }
            | SubscriptionOpsIntent::WithdrawPendingRunNow { .. }
            | SubscriptionOpsIntent::RequestPaidSyncPreview { .. }
            | SubscriptionOpsIntent::ConfirmApplyPaidSync { .. }
    )
}

#[derive(Serialize)]
struct JsonSubscriptionsSnapshot<'a> {
    node_id: &'a str,
    workspace_id: &'a str,
    can_manage: bool,
    groups: &'a [ProviderGroupState],
    #[serde(skip_serializing_if = "Option::is_none")]
    paid_sync_preview: Option<&'a PaidSyncPreviewState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_paid_sync_receipt: Option<&'a PaidSyncApplyReceiptState>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    in_flight_paid_sync_applies: &'a Vec<String>,
    loading_groups: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<&'a UiError>,
    closed: bool,
    pending_work: &'a [RedactedPendingWorkEntry],
}

fn serialize_subscriptions_snapshot(
    view: &SubscriptionOpsSnapshot,
    pending_work: &[RedactedPendingWorkEntry],
    can_manage: bool,
) -> Result<String, serde_json::Error> {
    let json_view = JsonSubscriptionsSnapshot {
        node_id: &view.node_id,
        workspace_id: &view.workspace_id,
        can_manage,
        groups: &view.groups,
        paid_sync_preview: view.paid_sync_preview.as_ref(),
        last_paid_sync_receipt: view.last_paid_sync_receipt.as_ref(),
        in_flight_paid_sync_applies: &view.in_flight_paid_sync_applies,
        loading_groups: view.loading_groups,
        last_error: view.last_error.as_ref(),
        closed: view.closed,
        pending_work,
    };
    serde_json::to_string(&json_view)
}

fn r3_classify_subscription_work(work: &SubscriptionOpsWork) -> WorkClassification {
    let classified = classify_subscription_work(work);
    let kind = serde_json::to_string(&classified.summary)
        .unwrap_or_else(|_| format!(r#"{{"kind":"{}"}}"#, classified.work_tag));
    WorkClassification {
        sensitive: true,
        kind: Some(kind),
        privileged: classified.is_write,
        irreversible_once_claimed: classified.irreversible_once_claimed,
        requires_two_phase_ack: false,
    }
}

fn subscription_cancel_meta_from_summary(summary: &serde_json::Value) -> SubscriptionCancelMeta {
    match summary.get("kind").and_then(|v| v.as_str()).unwrap_or("") {
        "run_subscription_now" => SubscriptionCancelMeta::RunNow {
            subscription_id: summary
                .get("subscription_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned(),
            request_id: summary
                .get("request_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned(),
        },
        "apply_paid_sync" => SubscriptionCancelMeta::ApplyPaidSync {
            command_id: summary
                .get("command_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned(),
            provider_id: summary
                .get("provider")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned(),
        },
        "list_group_subscriptions"
        | "ensure_subscription"
        | "preview_paid_sync"
        | "refresh_subscription_stats" => SubscriptionCancelMeta::Provider {
            provider_id: summary
                .get("provider_id")
                .and_then(|v| v.as_str())
                .map(str::to_owned),
        },
        _ => SubscriptionCancelMeta::Provider { provider_id: None },
    }
}

#[derive(uniffi::Object)]
pub struct TroveUiSubscriptions {
    session: UiSession<SubscriptionOps>,
    coordinator: Arc<AppCoordinator>,
    bound_node_id: String,
    bound_authority: Mutex<Option<(ManagementScope, u64)>>,
    requested_can_manage: Option<bool>,
    can_manage: Arc<AtomicBool>,
    revoked_by_retarget: AtomicBool,
    r3_meta: Arc<R3PrivateMeta<SubscriptionCancelMeta, SubscriptionOpsExpected>>,
    closed_flag: Arc<AtomicBool>,
    drain:
        Arc<R3PrivateHostDrain<SubscriptionOps, SubscriptionCancelMeta, SubscriptionOpsExpected>>,
    clock: Arc<dyn Fn() -> Option<u64> + Send + Sync>,
}

impl TroveUiSubscriptions {
    fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::Acquire)
    }

    fn can_manage_now(&self) -> bool {
        if self.is_closed()
            || self.revoked_by_retarget.load(Ordering::Acquire)
            || !self.can_manage.load(Ordering::Acquire)
        {
            return false;
        }
        let bound = self
            .bound_authority
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let Some((bound_scope, bound_epoch)) = *bound else {
            return false;
        };
        let Some((live_scope, live_epoch)) = self.coordinator.authorize_target(&self.bound_node_id)
        else {
            return false;
        };
        bound_scope == live_scope && bound_epoch == live_epoch
    }

    fn task_ref(&self, task_id: u64) -> TaskRef {
        TaskRef {
            session: self.session.owner_id(),
            generation: 1,
            id: task_id,
        }
    }

    async fn sync_live_capabilities(&self) {
        if self.is_closed() {
            return;
        }
        // P0-5: Serialize live authorization check and ClaimAuthority mutation under `bound_authority`
        // so concurrent revocation and `take_pending_work_json` can NEVER race!
        let (prev, next, newly_retarget_revoked) = {
            let mut bound = self
                .bound_authority
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (live_auth, retargeted_away) = {
                let state = self
                    .coordinator
                    .target_state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner());
                let live_auth =
                    state.authorize_target(&self.coordinator.node_id, &self.bound_node_id);
                let targets = state.configured_management_targets(&self.coordinator.node_id);
                let retargeted_away =
                    !targets.is_empty() && !targets.iter().any(|t| t.node_id == self.bound_node_id);
                (live_auth, retargeted_away)
            };
            let (next, newly_retarget_revoked) = if self.revoked_by_retarget.load(Ordering::Acquire)
            {
                (false, false)
            } else {
                let scope_changed = match (*bound, live_auth) {
                    (Some((prev_scope, _)), Some((next_scope, _))) => prev_scope != next_scope,
                    _ => false,
                };
                if bound.is_some() && (retargeted_away || scope_changed) {
                    self.revoked_by_retarget.store(true, Ordering::Release);
                    *bound = None;
                    (false, true)
                } else {
                    let allowed = self
                        .requested_can_manage
                        .map(|requested| requested && live_auth.is_some())
                        .unwrap_or(live_auth.is_some());
                    if allowed && let Some(auth) = live_auth {
                        *bound = Some(auth);
                    }
                    (allowed, false)
                }
            };
            self.r3_meta.authority.set_privileged(next);
            let prev = self.can_manage.swap(next, Ordering::AcqRel);
            (prev, next, newly_retarget_revoked)
        };
        let mut revoked_any = false;
        if !next {
            let reason =
                if newly_retarget_revoked || self.revoked_by_retarget.load(Ordering::Acquire) {
                    "target_changed"
                } else if self.coordinator.read_only_ceiling() {
                    "read_only_ceiling"
                } else {
                    "authorization_revoked"
                };
            let facts = self.session.fact_sender();
            let pending = self.session.pending_meta_raw().entries;
            for meta in pending {
                if !meta.privileged {
                    continue;
                }
                match meta.status {
                    HostWorkStatus::Queued => {
                        let summary = parse_redacted_summary(meta.kind.as_deref());
                        let cancel_meta = subscription_cancel_meta_from_summary(&summary);
                        if self.r3_meta.mark_cancel_notified(meta.task.id) {
                            facts.push(UiFactEvent {
                                cursor: 0,
                                kind: "work.cancel_task".into(),
                                json: serde_json::json!({
                                    "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                                    "reason": reason,
                                })
                                .to_string(),
                            });
                        }
                        let reply =
                            cancel_meta.into_failed_reply(UiError::permission_denied(format!(
                                "subscription write task {} cancelled due to {reason}",
                                meta.task.id
                            )));
                        let _ = self
                            .session
                            .complete_and_acknowledge_raw(meta.task, reply)
                            .await;
                        self.r3_meta.clear_task(meta.task.id);
                        revoked_any = true;
                    }
                    HostWorkStatus::Claimed => {
                        if meta.irreversible_once_claimed {
                            if self.r3_meta.mark_irreversible_revoked(meta.task.id) {
                                facts.push(UiFactEvent {
                                    cursor: 0,
                                    kind: "work.in_flight_irreversible".into(),
                                    json: serde_json::json!({
                                        "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                                        "reason": reason,
                                    })
                                    .to_string(),
                                });
                                revoked_any = true;
                            }
                        } else if self.r3_meta.mark_cancel_notified(meta.task.id) {
                            facts.push(UiFactEvent {
                                cursor: 0,
                                kind: "work.cancel_task".into(),
                                json: serde_json::json!({
                                    "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                                    "reason": reason,
                                })
                                .to_string(),
                            });
                            revoked_any = true;
                        }
                    }
                    HostWorkStatus::CancelRequested => {}
                }
            }
            if newly_retarget_revoked {
                facts.push(UiFactEvent {
                    cursor: 0,
                    kind: "authorization_revoked".into(),
                    json: serde_json::json!({
                        "node_id": self.bound_node_id,
                        "reason": reason,
                    })
                    .to_string(),
                });
            }
        }
        if prev != next || newly_retarget_revoked || revoked_any {
            let _ = self.session.republish_snapshot().await;
        }
    }
}

#[uniffi::export]
impl TroveUiSubscriptions {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    /// R3 decoupled redacted pending-work update stream (never contains sensitive payloads).
    pub fn pending_updates_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        self.session.pending_updates_json()
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _ = self.session.snapshot()?;
        let mut intent: SubscriptionOpsIntent = serde_json::from_str(&intent_json)
            .map_err(|err| UiFfiError::redacted_invalid_json("subscription intent", &err))?;
        if matches!(intent, SubscriptionOpsIntent::SetNodeId { .. }) {
            return Err(UiFfiError::PermissionDenied {
                message:
                    "retargeting bound management node_id via SetNodeId is forbidden; open a new session for the target node"
                        .into(),
            });
        }
        if matches!(intent, SubscriptionOpsIntent::PreviewClock { .. }) {
            return Err(UiFfiError::invalid_input(
                "preview clock is owned by Rust; host-provided clock intents are forbidden",
            ));
        }
        if let SubscriptionOpsIntent::ConfirmApplyPaidSync {
            ref mut sampled_unix_ms,
            ..
        } = intent
        {
            *sampled_unix_ms = (self.clock)();
        }
        let is_mutating = is_mutating_subscription_intent(&intent);
        if is_mutating && !self.can_manage_now() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "subscription mutations on node '{}' require matching management authorization and writable app state",
                    self.bound_node_id
                ),
            });
        }
        let envelope = self.session.dispatch(intent).await?;
        if is_mutating && !self.can_manage_now() {
            self.sync_live_capabilities().await;
            return self.session.snapshot();
        }
        Ok(envelope)
    }

    /// Refresh the active paid-sync preview's expiry flag using the trusted Rust clock.
    pub async fn refresh_paid_sync_clock(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let view = self.session.current_view()?;
        let Some(preview) = view.paid_sync_preview else {
            return self.session.snapshot();
        };
        self.session
            .dispatch(SubscriptionOpsIntent::PreviewClock {
                preview_id: preview.preview_id,
                expires_at_ms: preview.expires_at_ms,
                sampled_unix_ms: (self.clock)(),
            })
            .await
    }

    /// Return read-only redacted metadata and lifecycle state for all tracked host tasks
    /// (`[{"task_id", "state", "is_write", "irreversible_once_claimed", "work"}]`).
    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        let _ = self.session.snapshot()?;
        let pending = self.session.pending_meta_raw().entries;
        serde_json::to_string(&self.r3_meta.redacted_entries(&pending))
            .map_err(UiFfiError::serialization)
    }

    /// Host-execution-only one-shot claim backed by R3 `Engine::claim_ready` + `ClaimAuthority`
    /// returning queued executable tasks (`[{"task_id": u64, "work": SubscriptionOpsWork}]`)
    /// strictly once while open and authorized.
    pub async fn take_pending_work_json(&self) -> Result<String, UiFfiError> {
        let _ = self.session.snapshot()?;
        if self.is_closed() {
            return Ok("[]".into());
        }
        // P0-5: Atomically validate bound target, epoch, and live coordinator state AND claim
        // under `bound_authority`. NEVER restore privileged status from a stale observation!
        let claimed = {
            let bound = self
                .bound_authority
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let allow_writes = !self.is_closed()
                && !self.revoked_by_retarget.load(Ordering::Acquire)
                && self.can_manage.load(Ordering::Acquire)
                && match *bound {
                    Some((bound_scope, bound_epoch)) => {
                        let state = self
                            .coordinator
                            .target_state
                            .lock()
                            .unwrap_or_else(|err| err.into_inner());
                        !state.read_only_ceiling
                            && state
                                .authorize_target(&self.coordinator.node_id, &self.bound_node_id)
                                == Some((bound_scope, bound_epoch))
                    }
                    None => false,
                };
            if !allow_writes {
                self.r3_meta.authority.set_privileged(false);
            }
            let token = if allow_writes {
                self.r3_meta.authority.privileged_token()
            } else {
                self.r3_meta.authority.token()
            };
            match self.session.claim_ready(&token) {
                Ok(list) => list,
                Err(ClaimError::Closed | ClaimError::Unauthorized) => return Ok("[]".into()),
                Err(_) => return Ok("[]".into()),
            }
        };
        if claimed.is_empty() {
            return Ok("[]".into());
        }
        let mut executable = Vec::with_capacity(claimed.len());
        let mut expired_applies = Vec::new();
        for item in claimed {
            let task = item.task;
            let work = item.into_payload();
            if let SubscriptionOpsWork::ApplyPaidSync {
                expires_at_ms,
                ref command_id,
                ref preview_id,
                rule_version,
                ..
            } = work
            {
                let now = (self.clock)();
                if now.is_none_or(|ms| ms >= expires_at_ms) {
                    expired_applies.push((
                        task,
                        SubscriptionOpsReply::PaidSyncExpiredBeforeSend {
                            command_id: command_id.clone(),
                            preview_id: preview_id.clone(),
                            expires_at_ms,
                            rule_version,
                            sampled_unix_ms: now,
                        },
                    ));
                    continue;
                }
            }
            let classified = classify_subscription_work(&work);
            let expected = SubscriptionOps::expected(&work);
            self.r3_meta
                .record_claimed_meta(task.id, classified.cancel_meta, expected);
            executable.push(ClaimedWorkDirective {
                task_id: task.id,
                work,
            });
        }
        if !expired_applies.is_empty() {
            let _settle_guard = self.r3_meta.enter_settlement();
            for (task, reply) in expired_applies {
                let _ = self.session.complete_and_acknowledge_raw(task, reply).await;
                self.r3_meta.clear_task(task.id);
            }
        }
        let json = serde_json::to_string(&executable).map_err(UiFfiError::serialization)?;
        if !executable.is_empty() {
            let _ = self.session.republish_snapshot().await;
        }
        Ok(json)
    }

    pub async fn complete_work_json(
        &self,
        task_id: u64,
        reply_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _settle_guard = self.r3_meta.enter_settlement();
        let _ = self.session.snapshot()?;
        let mut reply: SubscriptionOpsReply = serde_json::from_str(&reply_json)
            .map_err(|err| UiFfiError::redacted_invalid_json("subscription reply", &err))?;
        sanitize_subscription_reply(&mut reply);
        match &mut reply {
            SubscriptionOpsReply::PaidSyncPreviewLoaded {
                sampled_unix_ms, ..
            }
            | SubscriptionOpsReply::PaidSyncExpiredBeforeSend {
                sampled_unix_ms, ..
            } => {
                *sampled_unix_ms = (self.clock)();
            }
            _ => {}
        }
        if let SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: Some(ref reply_node),
            ..
        } = reply
        {
            let trimmed = reply_node.trim();
            if !trimmed.is_empty() && trimmed != self.bound_node_id {
                return Err(UiFfiError::PermissionDenied {
                    message: format!(
                        "ProviderGroupsLoaded node_id '{trimmed}' does not match bound session node '{}'",
                        self.bound_node_id
                    ),
                });
            }
        }
        let task = self.task_ref(task_id);
        match self.session.host_work_status_raw(task) {
            None => Err(UiFfiError::NotFound {
                message: format!(
                    "no active claimed subscription host task {task_id} awaiting completion"
                ),
            }),
            Some(HostWorkStatus::Queued) => Err(UiFfiError::PermissionDenied {
                message: format!(
                    "cannot complete unclaimed subscription host task {task_id}; claim via take_pending_work_json first"
                ),
            }),
            Some(HostWorkStatus::Claimed | HostWorkStatus::CancelRequested) => {
                let Some((_, expected)) = self.r3_meta.get_claimed_meta(task_id) else {
                    return Err(UiFfiError::NotFound {
                        message: format!(
                            "no active claimed subscription host task {task_id} awaiting completion"
                        ),
                    });
                };
                if !validate_subscription_reply(&expected, &reply, &self.bound_node_id) {
                    return Err(UiFfiError::invalid_input(format!(
                        "reply does not match expected subscription task {task_id}"
                    )));
                }
                if self.session.disposition_raw(task) == Disposition::Outstanding {
                    let _ = self
                        .session
                        .complete_and_acknowledge_raw(task, reply)
                        .await?;
                    self.r3_meta.clear_task(task_id);
                    return self.session.snapshot();
                }
                // Task was already retired in Store by Close while CancelRequested in R3 Book.
                let _ = self.session.acknowledge_cancelled_raw(task);
                self.r3_meta.clear_task(task_id);
                self.session.republish_snapshot().await
            }
        }
    }

    /// Acknowledge host-side cancellation/abort of a claimed or cancel-requested task,
    /// marking it terminal and waking any pending `close()` drain.
    pub async fn acknowledge_task_cancelled(
        &self,
        task_id: u64,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _settle_guard = self.r3_meta.enter_settlement();
        let _ = self.session.current_view()?;
        let task = self.task_ref(task_id);
        match self.session.host_work_status_raw(task) {
            None | Some(HostWorkStatus::Queued) => {
                return Err(UiFfiError::NotFound {
                    message: format!("no active claimed host task {task_id} to acknowledge"),
                });
            }
            Some(HostWorkStatus::CancelRequested)
                if self.session.disposition_raw(task) == Disposition::Retired =>
            {
                let _ = self.session.acknowledge_cancelled_raw(task);
            }
            Some(HostWorkStatus::Claimed | HostWorkStatus::CancelRequested) => {
                let cancel_meta = self
                    .r3_meta
                    .get_claimed_meta(task_id)
                    .map(|(m, _)| m)
                    .unwrap_or(SubscriptionCancelMeta::Provider { provider_id: None });
                let reply = cancel_meta.into_failed_reply(UiError::cancelled());
                if self.session.disposition_raw(task) == Disposition::Outstanding {
                    let _ = self.session.complete_and_acknowledge_raw(task, reply).await;
                } else {
                    let _ = self.session.acknowledge_cancelled_raw(task);
                }
            }
        }
        self.r3_meta.clear_task(task_id);
        self.session.republish_snapshot().await
    }

    /// R3 batch cancellation acknowledgement for multiple claimed/cancel-requested tasks.
    pub async fn acknowledge_cancelled_batch(
        &self,
        task_ids: Vec<u64>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _settle_guard = self.r3_meta.enter_settlement();
        let _ = self.session.current_view()?;
        let mut retired_tasks = Vec::new();
        let mut outstanding_tasks = Vec::new();
        for task_id in task_ids {
            let task = self.task_ref(task_id);
            match self.session.host_work_status_raw(task) {
                Some(HostWorkStatus::CancelRequested)
                    if self.session.disposition_raw(task) == Disposition::Retired =>
                {
                    retired_tasks.push(task);
                }
                Some(HostWorkStatus::Claimed | HostWorkStatus::CancelRequested) => {
                    outstanding_tasks.push(task);
                }
                _ => {}
            }
        }
        if !retired_tasks.is_empty() {
            let _ = self.session.acknowledge_cancelled_batch_raw(&retired_tasks);
            for task in retired_tasks {
                self.r3_meta.clear_task(task.id);
            }
        }
        for task in outstanding_tasks {
            let cancel_meta = self
                .r3_meta
                .get_claimed_meta(task.id)
                .map(|(m, _)| m)
                .unwrap_or(SubscriptionCancelMeta::Provider { provider_id: None });
            let reply = cancel_meta.into_failed_reply(UiError::cancelled());
            let _ = self.session.complete_and_acknowledge_raw(task, reply).await;
            self.r3_meta.clear_task(task.id);
        }
        self.session.republish_snapshot().await
    }

    /// Begin graceful subscriptions session close, immediately cancelling queued tasks and
    /// emitting explicit `work.cancel_task` directives for all pending read and write tasks.
    pub async fn begin_close(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.closed_flag.store(true, Ordering::Release);
        self.drain.emit_close_cancellations(|v| v.closed).await;
        self.session.snapshot()
    }

    /// Gracefully and idempotently close this subscriptions session, emitting explicit
    /// `work.cancel_task` for all pending tasks and retaining the session & acknowledgement
    /// channel until every claimed host task and in-flight settlement finishes.
    pub async fn close(&self) -> UiCloseReport {
        self.drain.close_with(|v| v.closed).await
    }
}

impl ClosableSession for TroveUiSubscriptions {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiSubscriptions {
    fn drop(&mut self) {
        self.drain.on_handle_drop();
        if self.session.unacknowledged_cancellations_raw().is_empty()
            && self.r3_meta.in_flight_settlements.load(Ordering::Acquire) == 0
        {
            let drain = self.drain.clone();
            let _ = rust_runtime::spawn(async move {
                let _ = drain.close_with(|v| v.closed).await;
            });
        }
    }
}

// ============================================================================
// TroveUiRoutes (portable across native and wasm32)
// ============================================================================

#[derive(Clone)]
struct RouteCancelMeta {
    subscription_id: Option<String>,
}

impl RouteCancelMeta {
    fn into_failed_reply(self, error: UiError) -> RouteOpsReply {
        RouteOpsReply::Failed {
            subscription_id: self.subscription_id,
            error,
        }
    }
}

fn validate_route_reply(expected: &RouteOpsExpected, reply: &RouteOpsReply) -> bool {
    use RouteOpsExpected as E;
    use RouteOpsReply as R;
    match (expected, reply) {
        (E::Catalog, R::RoutesLoaded { .. })
        | (
            E::Catalog | E::Provider(_),
            R::Failed {
                subscription_id: None,
                ..
            },
        ) => true,
        (E::Provider(k), R::ProviderRouteOverridePersisted { provider_id, .. }) => k == provider_id,
        (
            E::Refresh(key),
            R::FeedRefreshed { subscription_id }
            | R::Failed {
                subscription_id: Some(subscription_id),
                ..
            },
        ) => key == subscription_id,
        (
            E::Mutation(k),
            R::MutationSucceeded { subscription_id }
            | R::Failed {
                subscription_id, ..
            },
        ) => k == subscription_id,
        _ => false,
    }
}

/// Redacted view of `RouteOpsWork` for observable snapshots and `facts()`.
/// NEVER exposes raw write-only subscribe URLs, tokens, or import file contents.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RedactedRouteOpsWork<'a> {
    ListRoutes {
        node_id: &'a str,
        #[serde(skip_serializing_if = "str::is_empty")]
        workspace_id: &'a str,
    },
    PersistProviderRouteOverride {
        node_id: &'a str,
        #[serde(skip_serializing_if = "str::is_empty")]
        workspace_id: &'a str,
        provider_id: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        route: Option<&'a RouteChoiceValue>,
    },
    SubscribeFeed {
        node_id: &'a str,
        subscription_id: &'a str,
        first_port: u32,
        fetch_route: &'a RouteChoiceValue,
        url_redacted: bool,
    },
    ImportFeed {
        node_id: &'a str,
        subscription_id: &'a str,
        first_port: u32,
        content_bytes: usize,
        url_redacted: bool,
    },
    RefreshFeed {
        node_id: &'a str,
        subscription_id: &'a str,
        fetch_route: &'a RouteChoiceValue,
    },
    EnableNode {
        node_id: &'a str,
        route_node_id: &'a str,
        enabled: bool,
    },
    PutPool {
        node_id: &'a str,
        pool: &'a RoutePoolDisplay,
    },
}

fn redact_route_work(work: &RouteOpsWork) -> RedactedRouteOpsWork<'_> {
    match work {
        RouteOpsWork::ListRoutes {
            node_id,
            workspace_id,
        } => RedactedRouteOpsWork::ListRoutes {
            node_id,
            workspace_id,
        },
        RouteOpsWork::PersistProviderRouteOverride {
            node_id,
            workspace_id,
            provider_id,
            route,
        } => RedactedRouteOpsWork::PersistProviderRouteOverride {
            node_id,
            workspace_id,
            provider_id,
            route: route.as_ref(),
        },
        RouteOpsWork::SubscribeFeed {
            node_id,
            subscription_id,
            first_port,
            fetch_route,
            ..
        } => RedactedRouteOpsWork::SubscribeFeed {
            node_id,
            subscription_id,
            first_port: *first_port,
            fetch_route,
            url_redacted: true,
        },
        RouteOpsWork::ImportFeed {
            node_id,
            subscription_id,
            content,
            first_port,
            ..
        } => RedactedRouteOpsWork::ImportFeed {
            node_id,
            subscription_id,
            first_port: *first_port,
            content_bytes: content.len(),
            url_redacted: true,
        },
        RouteOpsWork::RefreshFeed {
            node_id,
            subscription_id,
            fetch_route,
        } => RedactedRouteOpsWork::RefreshFeed {
            node_id,
            subscription_id,
            fetch_route,
        },
        RouteOpsWork::EnableNode {
            node_id,
            route_node_id,
            enabled,
        } => RedactedRouteOpsWork::EnableNode {
            node_id,
            route_node_id,
            enabled: *enabled,
        },
        RouteOpsWork::PutPool { node_id, pool } => RedactedRouteOpsWork::PutPool { node_id, pool },
    }
}

fn classify_route_work(work: &RouteOpsWork) -> ClassifiedHostWork<RouteCancelMeta> {
    let redacted = redact_route_work(work);
    let summary = serde_json::to_value(&redacted).unwrap_or(serde_json::Value::Null);
    let work_tag = summary
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("work")
        .to_owned();
    let (is_write, irreversible_once_claimed, subscription_id) = match work {
        RouteOpsWork::ListRoutes { .. } => (false, false, None),
        RouteOpsWork::SubscribeFeed {
            subscription_id, ..
        }
        | RouteOpsWork::ImportFeed {
            subscription_id, ..
        }
        | RouteOpsWork::RefreshFeed {
            subscription_id, ..
        } => (true, true, Some(subscription_id.clone())),
        RouteOpsWork::PersistProviderRouteOverride { .. }
        | RouteOpsWork::EnableNode { .. }
        | RouteOpsWork::PutPool { .. } => (true, true, None),
    };
    ClassifiedHostWork {
        is_write,
        irreversible_once_claimed,
        work_tag,
        summary,
        cancel_meta: RouteCancelMeta { subscription_id },
    }
}

fn is_mutating_route_intent(intent: &RouteOpsIntent) -> bool {
    matches!(
        intent,
        RouteOpsIntent::SubscribeRouteFeed { .. }
            | RouteOpsIntent::ImportRouteFeed { .. }
            | RouteOpsIntent::RefreshRouteFeed { .. }
            | RouteOpsIntent::EnableRouteNode { .. }
            | RouteOpsIntent::PutRoutePool { .. }
            | RouteOpsIntent::SetProviderOverride { .. }
            | RouteOpsIntent::ClearProviderOverride { .. }
    )
}

#[derive(Serialize)]
struct JsonRoutesSnapshot<'a> {
    node_id: &'a str,
    workspace_id: &'a str,
    can_manage: bool,
    catalog: &'a RouteCatalogSnapshot,
    provider_overrides: &'a BTreeMap<String, RouteChoiceValue>,
    frozen_active_routes: &'a BTreeMap<String, RouteChoiceValue>,
    refreshing_subscriptions: &'a BTreeSet<String>,
    loading: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<&'a UiError>,
    closed: bool,
    pending_work: &'a [RedactedPendingWorkEntry],
}

fn serialize_routes_snapshot(
    view: &RouteOpsSnapshot,
    workspace_id: &str,
    pending_work: &[RedactedPendingWorkEntry],
    can_manage: bool,
) -> Result<String, serde_json::Error> {
    let json_view = JsonRoutesSnapshot {
        node_id: &view.node_id,
        workspace_id,
        can_manage,
        catalog: &view.catalog,
        provider_overrides: &view.provider_overrides,
        frozen_active_routes: &view.frozen_active_routes,
        refreshing_subscriptions: &view.refreshing_subscriptions,
        loading: view.loading,
        last_error: view.last_error.as_ref(),
        closed: view.closed,
        pending_work,
    };
    serde_json::to_string(&json_view)
}

fn r3_classify_route_work(work: &RouteOpsWork) -> WorkClassification {
    let classified = classify_route_work(work);
    let kind = serde_json::to_string(&classified.summary)
        .unwrap_or_else(|_| format!(r#"{{"kind":"{}"}}"#, classified.work_tag));
    WorkClassification {
        sensitive: true,
        kind: Some(kind),
        privileged: classified.is_write,
        irreversible_once_claimed: classified.irreversible_once_claimed,
        requires_two_phase_ack: false,
    }
}

fn route_cancel_meta_from_summary(summary: &serde_json::Value) -> RouteCancelMeta {
    let subscription_id = match summary.get("kind").and_then(|v| v.as_str()).unwrap_or("") {
        "subscribe_feed" | "import_feed" | "refresh_feed" => summary
            .get("subscription_id")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        _ => None,
    };
    RouteCancelMeta { subscription_id }
}

#[derive(uniffi::Object)]
pub struct TroveUiRoutes {
    session: UiSession<RouteOps>,
    coordinator: Arc<AppCoordinator>,
    bound_node_id: String,
    bound_authority: Mutex<Option<(ManagementScope, u64)>>,
    requested_can_manage: Option<bool>,
    can_manage: Arc<AtomicBool>,
    revoked_by_retarget: AtomicBool,
    r3_meta: Arc<R3PrivateMeta<RouteCancelMeta, RouteOpsExpected>>,
    closed_flag: Arc<AtomicBool>,
    drain: Arc<R3PrivateHostDrain<RouteOps, RouteCancelMeta, RouteOpsExpected>>,
}

impl TroveUiRoutes {
    fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::Acquire)
    }

    fn can_manage_now(&self) -> bool {
        if self.is_closed()
            || self.revoked_by_retarget.load(Ordering::Acquire)
            || !self.can_manage.load(Ordering::Acquire)
        {
            return false;
        }
        let bound = self
            .bound_authority
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let Some((bound_scope, bound_epoch)) = *bound else {
            return false;
        };
        let Some((live_scope, live_epoch)) = self.coordinator.authorize_target(&self.bound_node_id)
        else {
            return false;
        };
        bound_scope == live_scope && bound_epoch == live_epoch
    }

    fn task_ref(&self, task_id: u64) -> TaskRef {
        TaskRef {
            session: self.session.owner_id(),
            generation: 1,
            id: task_id,
        }
    }

    async fn sync_live_capabilities(&self) {
        if self.is_closed() {
            return;
        }
        // P0-5: Serialize live authorization check and ClaimAuthority mutation under `bound_authority`
        // so concurrent revocation and `take_pending_work_json` can NEVER race!
        let (prev, next, newly_retarget_revoked) = {
            let mut bound = self
                .bound_authority
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (live_auth, retargeted_away) = {
                let state = self
                    .coordinator
                    .target_state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner());
                let live_auth =
                    state.authorize_target(&self.coordinator.node_id, &self.bound_node_id);
                let targets = state.configured_management_targets(&self.coordinator.node_id);
                let retargeted_away =
                    !targets.is_empty() && !targets.iter().any(|t| t.node_id == self.bound_node_id);
                (live_auth, retargeted_away)
            };
            let (next, newly_retarget_revoked) = if self.revoked_by_retarget.load(Ordering::Acquire)
            {
                (false, false)
            } else {
                let scope_changed = match (*bound, live_auth) {
                    (Some((prev_scope, _)), Some((next_scope, _))) => prev_scope != next_scope,
                    _ => false,
                };
                if bound.is_some() && (retargeted_away || scope_changed) {
                    self.revoked_by_retarget.store(true, Ordering::Release);
                    *bound = None;
                    (false, true)
                } else {
                    let allowed = self
                        .requested_can_manage
                        .map(|requested| requested && live_auth.is_some())
                        .unwrap_or(live_auth.is_some());
                    if allowed && let Some(auth) = live_auth {
                        *bound = Some(auth);
                    }
                    (allowed, false)
                }
            };
            self.r3_meta.authority.set_privileged(next);
            let prev = self.can_manage.swap(next, Ordering::AcqRel);
            (prev, next, newly_retarget_revoked)
        };
        let mut revoked_any = false;
        if !next {
            let reason =
                if newly_retarget_revoked || self.revoked_by_retarget.load(Ordering::Acquire) {
                    "target_changed"
                } else if self.coordinator.read_only_ceiling() {
                    "read_only_ceiling"
                } else {
                    "authorization_revoked"
                };
            let facts = self.session.fact_sender();
            let pending = self.session.pending_meta_raw().entries;
            for meta in pending {
                if !meta.privileged {
                    continue;
                }
                match meta.status {
                    HostWorkStatus::Queued => {
                        let summary = parse_redacted_summary(meta.kind.as_deref());
                        let cancel_meta = route_cancel_meta_from_summary(&summary);
                        if self.r3_meta.mark_cancel_notified(meta.task.id) {
                            facts.push(UiFactEvent {
                                cursor: 0,
                                kind: "work.cancel_task".into(),
                                json: serde_json::json!({
                                    "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                                    "reason": reason,
                                })
                                .to_string(),
                            });
                        }
                        let reply =
                            cancel_meta.into_failed_reply(UiError::permission_denied(format!(
                                "route write task {} cancelled due to {reason}",
                                meta.task.id
                            )));
                        let _ = self
                            .session
                            .complete_and_acknowledge_raw(meta.task, reply)
                            .await;
                        self.r3_meta.clear_task(meta.task.id);
                        revoked_any = true;
                    }
                    HostWorkStatus::Claimed => {
                        if meta.irreversible_once_claimed {
                            if self.r3_meta.mark_irreversible_revoked(meta.task.id) {
                                facts.push(UiFactEvent {
                                    cursor: 0,
                                    kind: "work.in_flight_irreversible".into(),
                                    json: serde_json::json!({
                                        "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                                        "reason": reason,
                                    })
                                    .to_string(),
                                });
                                revoked_any = true;
                            }
                        } else if self.r3_meta.mark_cancel_notified(meta.task.id) {
                            facts.push(UiFactEvent {
                                cursor: 0,
                                kind: "work.cancel_task".into(),
                                json: serde_json::json!({
                                    "task_id": trove_ui::u64_decimal_serde::format_canonical_u64(meta.task.id),
                                    "reason": reason,
                                })
                                .to_string(),
                            });
                            revoked_any = true;
                        }
                    }
                    HostWorkStatus::CancelRequested => {}
                }
            }
            if newly_retarget_revoked {
                facts.push(UiFactEvent {
                    cursor: 0,
                    kind: "authorization_revoked".into(),
                    json: serde_json::json!({
                        "node_id": self.bound_node_id,
                        "reason": reason,
                    })
                    .to_string(),
                });
            }
        }
        if prev != next || newly_retarget_revoked || revoked_any {
            let _ = self.session.republish_snapshot().await;
        }
    }
}

#[uniffi::export]
impl TroveUiRoutes {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    /// R3 decoupled redacted pending-work update stream (never contains sensitive payloads).
    pub fn pending_updates_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        self.session.pending_updates_json()
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _ = self.session.snapshot()?;
        let intent: RouteOpsIntent = serde_json::from_str(&intent_json)
            .map_err(|err| UiFfiError::redacted_invalid_json("route intent", &err))?;
        if matches!(intent, RouteOpsIntent::SetNodeId { .. }) {
            return Err(UiFfiError::PermissionDenied {
                message:
                    "retargeting bound management node_id via SetNodeId is forbidden; open a new session for the target node"
                        .into(),
            });
        }
        let is_mutating = is_mutating_route_intent(&intent);
        if is_mutating && !self.can_manage_now() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "route mutations on node '{}' require matching management authorization and writable app state",
                    self.bound_node_id
                ),
            });
        }
        let envelope = self.session.dispatch(intent).await?;
        if is_mutating && !self.can_manage_now() {
            self.sync_live_capabilities().await;
            return self.session.snapshot();
        }
        Ok(envelope)
    }

    /// Return read-only redacted metadata and lifecycle state for all tracked host tasks
    /// (`[{"task_id", "state", "is_write", "irreversible_once_claimed", "work"}]`).
    /// Never contains raw subscribe URLs, tokens, or import payloads.
    pub fn pending_work_json(&self) -> Result<String, UiFfiError> {
        let _ = self.session.snapshot()?;
        let pending = self.session.pending_meta_raw().entries;
        serde_json::to_string(&self.r3_meta.redacted_entries(&pending))
            .map_err(UiFfiError::serialization)
    }

    /// Host-execution-only one-shot claim backed by R3 `Engine::claim_ready` + `ClaimAuthority`
    /// returning queued executable tasks (`[{"task_id": u64, "work": RouteOpsWork}]`)
    /// strictly once while open and authorized. Moves write-only subscribe URLs and import
    /// payloads out of `rust-state`'s private vault on claim.
    pub async fn take_pending_work_json(&self) -> Result<String, UiFfiError> {
        let _ = self.session.snapshot()?;
        if self.is_closed() {
            return Ok("[]".into());
        }
        // P0-5: Atomically validate bound target, epoch, and live coordinator state AND claim
        // under `bound_authority`. NEVER restore privileged status from a stale observation!
        let claimed = {
            let bound = self
                .bound_authority
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let allow_writes = !self.is_closed()
                && !self.revoked_by_retarget.load(Ordering::Acquire)
                && self.can_manage.load(Ordering::Acquire)
                && match *bound {
                    Some((bound_scope, bound_epoch)) => {
                        let state = self
                            .coordinator
                            .target_state
                            .lock()
                            .unwrap_or_else(|err| err.into_inner());
                        !state.read_only_ceiling
                            && state
                                .authorize_target(&self.coordinator.node_id, &self.bound_node_id)
                                == Some((bound_scope, bound_epoch))
                    }
                    None => false,
                };
            if !allow_writes {
                self.r3_meta.authority.set_privileged(false);
            }
            let token = if allow_writes {
                self.r3_meta.authority.privileged_token()
            } else {
                self.r3_meta.authority.token()
            };
            match self.session.claim_ready(&token) {
                Ok(list) => list,
                Err(ClaimError::Closed | ClaimError::Unauthorized) => return Ok("[]".into()),
                Err(_) => return Ok("[]".into()),
            }
        };
        if claimed.is_empty() {
            return Ok("[]".into());
        }
        let mut executable = Vec::with_capacity(claimed.len());
        for item in claimed {
            let task = item.task;
            let work = item.into_payload();
            let classified = classify_route_work(&work);
            let expected = RouteOps::expected(&work);
            self.r3_meta
                .record_claimed_meta(task.id, classified.cancel_meta, expected);
            executable.push(ClaimedWorkDirective {
                task_id: task.id,
                work,
            });
        }
        let json = serde_json::to_string(&executable).map_err(UiFfiError::serialization)?;
        if !executable.is_empty() {
            let _ = self.session.republish_snapshot().await;
        }
        Ok(json)
    }

    pub async fn complete_work_json(
        &self,
        task_id: u64,
        reply_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _settle_guard = self.r3_meta.enter_settlement();
        let _ = self.session.snapshot()?;
        let mut reply: RouteOpsReply = serde_json::from_str(&reply_json)
            .map_err(|err| UiFfiError::redacted_invalid_json("route reply", &err))?;
        sanitize_route_reply(&mut reply);
        let task = self.task_ref(task_id);
        match self.session.host_work_status_raw(task) {
            None => Err(UiFfiError::NotFound {
                message: format!("no active claimed route host task {task_id} awaiting completion"),
            }),
            Some(HostWorkStatus::Queued) => Err(UiFfiError::PermissionDenied {
                message: format!(
                    "cannot complete unclaimed route host task {task_id}; claim via take_pending_work_json first"
                ),
            }),
            Some(HostWorkStatus::Claimed | HostWorkStatus::CancelRequested) => {
                let Some((_, expected)) = self.r3_meta.get_claimed_meta(task_id) else {
                    return Err(UiFfiError::NotFound {
                        message: format!(
                            "no active claimed route host task {task_id} awaiting completion"
                        ),
                    });
                };
                if !validate_route_reply(&expected, &reply) {
                    return Err(UiFfiError::invalid_input(format!(
                        "reply does not match expected route task {task_id}"
                    )));
                }
                if self.session.disposition_raw(task) == Disposition::Outstanding {
                    let _ = self
                        .session
                        .complete_and_acknowledge_raw(task, reply)
                        .await?;
                    self.r3_meta.clear_task(task_id);
                    return self.session.snapshot();
                }
                let _ = self.session.acknowledge_cancelled_raw(task);
                self.r3_meta.clear_task(task_id);
                self.session.republish_snapshot().await
            }
        }
    }

    /// Acknowledge host-side cancellation/abort of a claimed or cancel-requested task,
    /// marking it terminal and waking any pending `close()` drain.
    pub async fn acknowledge_task_cancelled(
        &self,
        task_id: u64,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _settle_guard = self.r3_meta.enter_settlement();
        let _ = self.session.current_view()?;
        let task = self.task_ref(task_id);
        match self.session.host_work_status_raw(task) {
            None | Some(HostWorkStatus::Queued) => {
                return Err(UiFfiError::NotFound {
                    message: format!("no active claimed host task {task_id} to acknowledge"),
                });
            }
            Some(HostWorkStatus::CancelRequested)
                if self.session.disposition_raw(task) == Disposition::Retired =>
            {
                let _ = self.session.acknowledge_cancelled_raw(task);
            }
            Some(HostWorkStatus::Claimed | HostWorkStatus::CancelRequested) => {
                let cancel_meta = self
                    .r3_meta
                    .get_claimed_meta(task_id)
                    .map(|(m, _)| m)
                    .unwrap_or(RouteCancelMeta {
                        subscription_id: None,
                    });
                let reply = cancel_meta.into_failed_reply(UiError::cancelled());
                if self.session.disposition_raw(task) == Disposition::Outstanding {
                    let _ = self.session.complete_and_acknowledge_raw(task, reply).await;
                } else {
                    let _ = self.session.acknowledge_cancelled_raw(task);
                }
            }
        }
        self.r3_meta.clear_task(task_id);
        self.session.republish_snapshot().await
    }

    /// R3 batch cancellation acknowledgement for multiple claimed/cancel-requested tasks.
    pub async fn acknowledge_cancelled_batch(
        &self,
        task_ids: Vec<u64>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _settle_guard = self.r3_meta.enter_settlement();
        let _ = self.session.current_view()?;
        let mut retired_tasks = Vec::new();
        let mut outstanding_tasks = Vec::new();
        for task_id in task_ids {
            let task = self.task_ref(task_id);
            match self.session.host_work_status_raw(task) {
                Some(HostWorkStatus::CancelRequested)
                    if self.session.disposition_raw(task) == Disposition::Retired =>
                {
                    retired_tasks.push(task);
                }
                Some(HostWorkStatus::Claimed | HostWorkStatus::CancelRequested) => {
                    outstanding_tasks.push(task);
                }
                _ => {}
            }
        }
        if !retired_tasks.is_empty() {
            let _ = self.session.acknowledge_cancelled_batch_raw(&retired_tasks);
            for task in retired_tasks {
                self.r3_meta.clear_task(task.id);
            }
        }
        for task in outstanding_tasks {
            let cancel_meta = self
                .r3_meta
                .get_claimed_meta(task.id)
                .map(|(m, _)| m)
                .unwrap_or(RouteCancelMeta {
                    subscription_id: None,
                });
            let reply = cancel_meta.into_failed_reply(UiError::cancelled());
            let _ = self.session.complete_and_acknowledge_raw(task, reply).await;
            self.r3_meta.clear_task(task.id);
        }
        self.session.republish_snapshot().await
    }

    /// Begin graceful routes session close, immediately cancelling queued tasks and emitting
    /// explicit `work.cancel_task` directives for all pending read and write tasks.
    pub async fn begin_close(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.closed_flag.store(true, Ordering::Release);
        self.drain.emit_close_cancellations(|v| v.closed).await;
        self.session.snapshot()
    }

    /// Gracefully and idempotently close this routes session, emitting explicit
    /// `work.cancel_task` for all pending tasks and retaining the session & acknowledgement
    /// channel until every claimed host task and in-flight settlement finishes.
    pub async fn close(&self) -> UiCloseReport {
        self.drain.close_with(|v| v.closed).await
    }
}

impl ClosableSession for TroveUiRoutes {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiRoutes {
    fn drop(&mut self) {
        self.drain.on_handle_drop();
        if self.session.unacknowledged_cancellations_raw().is_empty()
            && self.r3_meta.in_flight_settlements.load(Ordering::Acquire) == 0
        {
            let drain = self.drain.clone();
            let _ = rust_runtime::spawn(async move {
                let _ = drain.close_with(|v| v.closed).await;
            });
        }
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    fn sample_save_as_cmd(
        command_id: &str,
        source_item_id: Option<&str>,
        new_name: &str,
    ) -> PendingSaveAsCommand {
        let mut spec = app_builtin_views_with_refs(
            &AppBuiltinMountRefs::default(),
            CANONICAL_BUILTIN_SIMILAR_SEED.to_owned(),
        )
        .into_iter()
        .next()
        .expect("builtin view preset")
        .spec;
        spec.name = new_name.to_owned();
        PendingSaveAsCommand {
            command_id: command_id.to_owned(),
            source_item_id: source_item_id.map(str::to_owned),
            new_name: new_name.to_owned(),
            spec,
            awaiting_reconcile: false,
            reason: None,
        }
    }

    #[cfg(unix)]
    #[test]
    fn pairing_precheck_unknown_connect_error_classifies_as_reconcile_unknown() {
        let ui_err = crate::library::authorized::map_pairing_connect_error_to_ui(
            ConnectError::new(ErrorCode::Unknown, "transient unknown transport error"),
        );
        assert_eq!(ui_err.code, UiErrorCode::OutcomeUnknown);
        assert!(matches!(
            classify_reconcile_precheck_error(ui_err),
            ReconcileOutcome::Unknown { .. }
        ));

        let revoked_err = crate::library::authorized::map_pairing_connect_error_to_ui(
            ConnectError::failed_precondition("pairing is disabled"),
        );
        assert_eq!(revoked_err.code, UiErrorCode::PermissionDenied);
        assert!(matches!(
            classify_reconcile_precheck_error(revoked_err),
            ReconcileOutcome::ConfirmedFailed { .. }
        ));
    }

    #[tokio::test]
    async fn save_as_requires_the_correct_durable_command_before_each_attempt() {
        let store = SaveAsLedgerStore::new();
        let checkpoints = save_as::Checkpoints::default();
        let key = PendingSaveAsKey::new("default", Some("view-src-1".into()));
        let original = sample_save_as_cmd("copy", Some("view-src-1"), "First");
        let mut attempt = checkpoints
            .begin(&store, "lib:A", key.clone(), original.clone())
            .unwrap();
        let first = checkpoints.current().unwrap();
        assert!(!checkpoints.confirm("not-live", None).unwrap());
        let wrong_library = store.export_json("lib:B", "default").unwrap();
        assert!(
            checkpoints
                .confirm(&first.token, Some(&wrong_library))
                .is_err()
        );
        let snapshot = store.export_json("lib:A", "default").unwrap();
        assert!(
            checkpoints
                .confirm(&first.token, Some(&snapshot.replace("First", "Second")))
                .is_err()
        );
        assert!(checkpoints.confirm(&first.token, None).unwrap());
        assert!(!attempt.persisted().await);
        drop(attempt);
        let changed = sample_save_as_cmd("copy", Some("view-src-1"), "Second");
        assert!(
            checkpoints
                .begin(&store, "lib:A", key.clone(), changed)
                .is_err()
        );
        let next = checkpoints
            .begin(&store, "lib:A", key.clone(), original.clone())
            .unwrap();
        let token = checkpoints.current().unwrap().token;
        assert_ne!(first.token, token);
        assert!(!checkpoints.confirm(&first.token, Some(&snapshot)).unwrap());
        drop(next);
        assert!(!checkpoints.confirm(&token, Some(&snapshot)).unwrap());
        let reopened = SaveAsLedgerStore::new();
        reopened
            .restore_json("lib:A", "default", &snapshot)
            .unwrap();
        let restored = reopened.get_for_key(&key).unwrap();
        assert_eq!(restored.command_id, original.command_id);
        assert!(restored.awaiting_reconcile);
        let mut last = checkpoints
            .begin(&reopened, "lib:A", key, restored)
            .unwrap();
        let checkpoint = checkpoints.current().unwrap();
        let committed = reopened.export_json("lib:A", "default").unwrap();
        assert!(
            checkpoints
                .confirm(&checkpoint.token, Some(&committed))
                .unwrap()
        );
        assert!(last.persisted().await);
        assert!(
            !checkpoints
                .confirm(&checkpoint.token, Some(&committed))
                .unwrap()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rating_checkpoint_recovers_committed_receipt_by_original_id() {
        use trove_core::library::{ItemContentKind, ItemMutation, catalog};

        let dir = tempfile::tempdir().unwrap();
        let lib = TroveLibrary::initialize_local(
            dir.path().join("library").to_string_lossy().into_owned(),
            "rating-recovery".into(),
        )
        .await
        .unwrap();
        let app = TroveUiApp::from_library(lib.clone(), "node".into(), None).unwrap();
        let created = app
            .core_library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), catalog::WORK_TYPE.into()],
                    title: "Rating recovery".into(),
                    properties: [(catalog::facts::SOURCE_PROVIDER.into(), "fixture".into())].into(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let original = uuid::Uuid::now_v7().to_string();
        let tx = Store::new(ActionCenter::new()).send(ActionIntent::RateWork {
            command_id: original.clone(),
            work_id: created.created_items["w"].clone(),
            binding_id: None,
            expected_version: None,
            previous_rating100: None,
            input: trove_ui::WorkRatingInput::Stars { stars: 4 },
            active_filter_may_exclude: false,
        });
        let [rust_state::Effect::Run { work, .. }] = tx.step.effects.as_slice() else {
            panic!("expected one rating write");
        };
        let store = app.command_store.as_ref();
        store
            .current_journal()
            .checkpoint_rating(&store.workspace_id, &tx.view, work)
            .await
            .unwrap();

        // Commit once, then lose the reply before the FFI driver can settle the journal.
        let committed =
            execute_action_work_with_store(&app.core_library, store, work.clone()).await;
        let ActionReply::Succeeded { receipt, .. } = committed else {
            panic!("expected a committed rating");
        };
        let mut restored = Store::new(ActionCenter::from_persisted(
            store.load_unresolved().await.unwrap(),
        ));
        let lookup = restored.send(ActionIntent::ReconcilePending);
        let [
            rust_state::Effect::Run {
                work: check @ ActionWork::ReconcileCommand { .. },
                ..
            },
        ] = lookup.step.effects.as_slice()
        else {
            panic!("expected one receipt lookup");
        };
        let reply = execute_action_work_with_journal_checkpoint(
            &app.core_library,
            store,
            &app.coordinator,
            check.clone(),
            || None,
        )
        .await;
        let ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::ConfirmedSucceeded { receipt: recovered },
        } = reply
        else {
            panic!("expected confirmation from the durable receipt");
        };
        assert_eq!(command_id, original);
        assert_eq!(recovered.command_id, original);
        assert_eq!(recovered.new_rating100, Some(80));
        assert_eq!(recovered.confirmed_version, receipt.confirmed_version);
        assert!(store.load_unresolved().await.unwrap().is_empty());
        assert!(app.close().await.clean);
        assert_eq!(lib.close().await.first_error, None);
    }

    #[test]
    fn closed_reconcile_preserves_rating_id_until_a_live_receipt_check() {
        let mut center = Store::new(ActionCenter::new());
        let rate = |id: &str| ActionIntent::RateWork {
            command_id: id.into(),
            work_id: "work".into(),
            binding_id: None,
            expected_version: None,
            previous_rating100: None,
            input: trove_ui::WorkRatingInput::Stars { stars: 4 },
            active_filter_may_exclude: false,
        };
        let _ = center.send(rate("original"));
        let _ = center.send(ActionIntent::ConnectionInterrupted {
            reason: "offline".into(),
        });
        for outcome in [
            classify_reconcile_precheck_error(UiError::new(UiErrorCode::Closed, "watch ended")),
            ReconcileOutcome::ConfirmedNotApplied,
        ] {
            center = Store::new(ActionCenter::from_persisted(
                center.state().unresolved_commands(),
            ));
            let check = center.send(ActionIntent::ReconcilePending);
            let [
                rust_state::Effect::Run {
                    id,
                    work: ActionWork::ReconcileCommand { command_id, .. },
                    ..
                },
            ] = check.step.effects.as_slice()
            else {
                panic!("expected one original receipt lookup");
            };
            assert_eq!(command_id, "original");
            let _ = center.receive(
                *id,
                ActionReply::Reconciled {
                    command_id: command_id.clone(),
                    outcome,
                },
            );
        }
        assert!(center.state().unresolved_commands().is_empty());
        assert!(matches!(
            center.send(rate("next")).step.effects.as_slice(),
            [rust_state::Effect::Run { work: ActionWork::ExecuteWorkRating { command_id, .. }, .. }] if command_id == "next"
        ));
    }

    #[test]
    fn closed_save_as_recheck_retains_original_command_in_checkpoint() {
        let ledger = SaveAsLedgerStore::new();
        let key = PendingSaveAsKey::new("default", Some("source".into()));
        ledger
            .record_in_flight(
                key.clone(),
                sample_save_as_cmd("original", Some("source"), "Copy"),
            )
            .unwrap();
        let error =
            ledger.save_as_failed("original", UiError::new(UiErrorCode::Closed, "watch ended"));
        assert!(is_uncertain_save_as_error(&error));
        let checkpoint = ledger.export_json("library", "default").unwrap();
        let restored = SaveAsLedgerStore::new();
        restored
            .restore_json("library", "default", &checkpoint)
            .unwrap();
        let pending = restored.get_for_key(&key).unwrap();
        assert_eq!(pending.command_id, "original");
        assert!(pending.awaiting_reconcile);
        let _ = restored.save_as_failed("original", UiError::permission_denied("revoked"));
        assert!(restored.get_for_key(&key).is_none());
    }

    #[test]
    fn save_as_ledger_atomic_command_id_isolation_and_library_identity_guard() {
        let store = SaveAsLedgerStore::new();
        let key = PendingSaveAsKey::new("default", Some("view-src-1".into()));

        // Concurrent editors A (C1) and B (C2) on the exact same source never overwrite each other.
        let c1 = sample_save_as_cmd("cmd-c1", Some("view-src-1"), "Copy A");
        let c2 = sample_save_as_cmd("cmd-c2", Some("view-src-1"), "Copy B");
        store.record_in_flight(key.clone(), c1.clone()).unwrap();
        store.mark_uncertain("cmd-c1", "timeout".into());
        store.record_in_flight(key.clone(), c2.clone()).unwrap();
        store.mark_uncertain("cmd-c2", "timeout".into());

        // Settling A's C1 removes ONLY C1; B's C2 remains intact!
        store.settle_command_id("cmd-c1");
        assert!(store.is_settled("cmd-c1"));
        let remaining = store.get_for_key(&key).expect("C2 must remain intact");
        assert_eq!(remaining.command_id, "cmd-c2");

        // Late close/Drop on Editor A holding stale C1 MUST NOT resurrect C1 or overwrite C2!
        store.retain_on_close(key.clone(), c1);
        let after_late_close = store.get_for_key(&key).expect("C2 still intact");
        assert_eq!(after_late_close.command_id, "cmd-c2");

        // Export scoped to library A; restoring into library B (same workspace!) fails closed.
        let exported = store.export_json("lib:v1:aaa", "default").unwrap();
        let target_b = SaveAsLedgerStore::new();
        let err = target_b
            .restore_json("lib:v1:bbb", "default", &exported)
            .expect_err("foreign library ledger must fail closed");
        assert!(matches!(err, UiFfiError::PermissionDenied { .. }));
        assert!(target_b.get_for_key(&key).is_none());

        // Restoring into matching library A succeeds and preserves C2.
        let target_a = SaveAsLedgerStore::new();
        target_a
            .restore_json("lib:v1:aaa", "default", &exported)
            .expect("matching library identity restores cleanly");
        assert_eq!(
            target_a.get_for_key(&key).map(|c| c.command_id),
            Some("cmd-c2".into())
        );
    }

    #[test]
    fn save_as_checkpoint_rejects_stale_concurrent_ledger_snapshot() {
        let ledger = SaveAsLedgerStore::new();
        let key_a = PendingSaveAsKey::new("default", Some("view-a".into()));
        let key_b = PendingSaveAsKey::new("default", Some("view-b".into()));
        let key_c = PendingSaveAsKey::new("default", Some("view-c".into()));
        let cmd_a = sample_save_as_cmd("cmd-a", Some("view-a"), "Copy A");
        let cmd_b = sample_save_as_cmd("cmd-b", Some("view-b"), "Copy B");
        let cmd_c = sample_save_as_cmd("cmd-c", Some("view-c"), "Copy C");

        let cp_a = save_as::Checkpoints::default();
        let cp_b = save_as::Checkpoints::default();
        let cp_c = save_as::Checkpoints::default();

        let _permit_a = cp_a
            .begin(&ledger, "lib:v1:shared", key_a.clone(), cmd_a)
            .unwrap();
        let token_a = cp_a.current().unwrap().token;
        let stale_a = ledger.export_json("lib:v1:shared", "default").unwrap();

        // Concurrent editor B mutates the shared ledger before A confirms.
        let _permit_b = cp_b
            .begin(&ledger, "lib:v1:shared", key_b.clone(), cmd_b)
            .unwrap();
        let token_b = cp_b.current().unwrap().token;

        // Confirming A with its stale pre-B snapshot MUST be rejected without consuming token_a!
        let err = cp_a
            .confirm(&token_a, Some(&stale_a))
            .expect_err("stale ledger snapshot must be rejected");
        assert!(matches!(err, UiFfiError::InvalidInput { .. }));
        assert_eq!(cp_a.current().map(|c| c.token), Some(token_a.clone()));

        // Re-exporting the current ledger (containing both A and B) allows both to confirm.
        let fresh = ledger.export_json("lib:v1:shared", "default").unwrap();
        assert!(cp_a.confirm(&token_a, Some(&fresh)).unwrap());
        assert!(cp_b.confirm(&token_b, Some(&fresh)).unwrap());

        // Restoring the confirmed snapshot preserves both unresolved commands.
        let restored = SaveAsLedgerStore::new();
        restored
            .restore_json("lib:v1:shared", "default", &fresh)
            .unwrap();
        assert_eq!(
            restored.get_for_key(&key_a).map(|c| c.command_id),
            Some("cmd-a".into())
        );
        assert_eq!(
            restored.get_for_key(&key_b).map(|c| c.command_id),
            Some("cmd-b".into())
        );

        // After B settles and C begins, confirming C with the old snapshot is also rejected.
        ledger.settle_command_id("cmd-b");
        let _permit_c = cp_c.begin(&ledger, "lib:v1:shared", key_c, cmd_c).unwrap();
        let token_c = cp_c.current().unwrap().token;
        assert!(matches!(
            cp_c.confirm(&token_c, Some(&fresh)),
            Err(UiFfiError::InvalidInput { .. })
        ));
    }

    #[test]
    fn serialize_activity_snapshot_preserves_active_filters() {
        let session = ActivitySession::new("node-1", "ws-1");
        let mut store = rust_state::Store::new(session);
        let out = store.send(ActivityIntent::LoadJobs {
            status_filter: Some("failed".into()),
            provider_filter: Some("trove.browser".into()),
            origin_filter: Some("capture".into()),
            reset: true,
        });
        let pending = rust_state::Pending::default();
        let json = serialize_activity_snapshot(
            &out.view,
            Directives {
                instance_id: "test-session",
                session: "test-session",
                pending: &pending,
            },
        )
        .expect("serialize activity snapshot");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid json");
        assert_eq!(parsed["status_filter"].as_str(), Some("failed"));
        assert_eq!(parsed["provider_filter"].as_str(), Some("trove.browser"));
        assert_eq!(parsed["origin_filter"].as_str(), Some("capture"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn subscriptions_and_routes_sessions_host_driven_lifecycle_and_fail_closed_gating() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("local-lib");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-1".into())
                .await
                .expect("initialize_local");
        let app = TroveUiApp::from_library(lib.clone(), "node-local".into(), None)
            .expect("TroveUiApp::from_library");

        // 1. A fresh local native library authorizes ONLY its local node (`node-local`);
        //    explicitly revoking management authorization MUST fail closed (`can_manage == false`)
        //    for both existing and newly opened sessions (even when caller requests `Some(true)`).
        let subs_initial = app
            .open_subscriptions(None, None)
            .expect("open_subscriptions initial");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&subs_initial.snapshot().unwrap().json)
                .unwrap()["can_manage"],
            true
        );
        app.set_management_authorization(false, false, None)
            .await
            .expect("disable management authorization");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&subs_initial.snapshot().unwrap().json)
                .unwrap()["can_manage"],
            false
        );
        assert!(subs_initial.close().await.clean);

        let subs = app
            .open_subscriptions(Some("nas-1".into()), Some(true))
            .expect("open_subscriptions");
        let routes = app
            .open_routes(Some("nas-1".into()), Some(true))
            .expect("open_routes");
        let subs_ro_opt_in = app
            .open_subscriptions(Some("nas-1".into()), Some(false))
            .expect("open_subscriptions opt-in read-only");
        let routes_ro_opt_in = app
            .open_routes(Some("nas-1".into()), Some(false))
            .expect("open_routes opt-in read-only");

        let subs_snap0: serde_json::Value =
            serde_json::from_str(&subs.snapshot().unwrap().json).unwrap();
        assert_eq!(subs_snap0["node_id"], "nas-1");
        assert_eq!(subs_snap0["workspace_id"], "ws-1");
        assert_eq!(subs_snap0["can_manage"], false);
        assert_eq!(subs_snap0["pending_work"], serde_json::json!([]));

        let routes_snap0: serde_json::Value =
            serde_json::from_str(&routes.snapshot().unwrap().json).unwrap();
        assert_eq!(routes_snap0["node_id"], "nas-1");
        assert_eq!(routes_snap0["workspace_id"], "ws-1");
        assert_eq!(routes_snap0["can_manage"], false);
        assert_eq!(routes_snap0["pending_work"], serde_json::json!([]));

        // Mutating intents fail closed while unauthorized and emit zero pending work.
        let toggle_intent = serde_json::to_string(&SubscriptionOpsIntent::ToggleEnabled {
            command_id: "cmd-toggle-unauth".into(),
            subscription_id: "sub-1".into(),
            enabled: false,
            clear_credential_pause: false,
        })
        .unwrap();
        assert!(matches!(
            subs.dispatch_json(toggle_intent.clone()).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert_eq!(subs.pending_work_json().unwrap(), "[]");

        let enable_node_intent = serde_json::to_string(&RouteOpsIntent::EnableRouteNode {
            node_id: "edge-1".into(),
            enabled: true,
        })
        .unwrap();
        assert!(matches!(
            routes.dispatch_json(enable_node_intent.clone()).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert_eq!(routes.pending_work_json().unwrap(), "[]");

        // 2. Read-only queries work even when `can_manage == false` and complete via `complete_work_json`.
        let mut sub_facts = subs.facts();
        let mut route_facts = routes.facts();

        let load_groups_env = subs
            .dispatch_json(
                serde_json::to_string(&SubscriptionOpsIntent::LoadProviderGroups).unwrap(),
            )
            .await
            .expect("LoadProviderGroups");
        let load_groups_snap: serde_json::Value =
            serde_json::from_str(&load_groups_env.json).unwrap();
        assert_eq!(load_groups_snap["loading_groups"], true);
        let sub_pending: Vec<serde_json::Value> =
            serde_json::from_str(&subs.pending_work_json().unwrap()).unwrap();
        assert_eq!(sub_pending.len(), 1);
        assert_eq!(sub_pending[0]["state"], "queued");
        assert_eq!(sub_pending[0]["work"]["kind"], "list_provider_groups");
        let sub_claimed: Vec<serde_json::Value> =
            serde_json::from_str(&subs.take_pending_work_json().await.unwrap()).unwrap();
        assert_eq!(sub_claimed.len(), 1);
        assert_eq!(sub_claimed[0]["work"]["kind"], "list_provider_groups");
        assert_eq!(subs.take_pending_work_json().await.unwrap(), "[]");
        let sub_load_task_id = trove_ui::u64_decimal_serde::parse_canonical_u64(
            sub_claimed[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();

        let sub_work_fact = sub_facts.next().await.expect("work fact").expect("fact ok");
        assert_eq!(sub_work_fact.kind, "work.list_provider_groups");

        let groups_loaded = subs
            .complete_work_json(
                sub_load_task_id,
                serde_json::to_string(&SubscriptionOpsReply::ProviderGroupsLoaded {
                    node_id: Some("nas-1".into()),
                    groups: vec![ProviderGroupState {
                        provider_id: "example.provider".into(),
                        label: "Example Provider".into(),
                        plugin_available: true,
                        authorized: true,
                        unavailable_reason: None,
                        total_subscription_count: 0,
                        supports_paid_sync: false,
                        provider_route_override: None,
                        route_ready: true,
                        route_unavailable_reason: None,
                        accounts: Vec::new(),
                        manifest_metadata: None,
                        entries: Vec::new(),
                        next_cursor: None,
                        has_more: false,
                        loading_page: false,
                    }],
                })
                .unwrap(),
            )
            .await
            .expect("complete ProviderGroupsLoaded");
        let groups_snap: serde_json::Value = serde_json::from_str(&groups_loaded.json).unwrap();
        assert_eq!(groups_snap["loading_groups"], false);
        assert_eq!(groups_snap["groups"][0]["provider_id"], "example.provider");
        assert_eq!(subs.pending_work_json().unwrap(), "[]");

        let load_routes_env = routes
            .dispatch_json(serde_json::to_string(&RouteOpsIntent::LoadRoutes).unwrap())
            .await
            .expect("LoadRoutes");
        assert_eq!(load_routes_env.generation, 0);
        let route_pending: Vec<serde_json::Value> =
            serde_json::from_str(&routes.pending_work_json().unwrap()).unwrap();
        assert_eq!(route_pending.len(), 1);
        assert_eq!(route_pending[0]["state"], "queued");
        assert_eq!(route_pending[0]["work"]["kind"], "list_routes");
        assert_eq!(route_pending[0]["work"]["workspace_id"], "ws-1");
        let route_claimed: Vec<serde_json::Value> =
            serde_json::from_str(&routes.take_pending_work_json().await.unwrap()).unwrap();
        assert_eq!(route_claimed.len(), 1);
        assert_eq!(route_claimed[0]["work"]["kind"], "list_routes");
        let route_load_task_id = trove_ui::u64_decimal_serde::parse_canonical_u64(
            route_claimed[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();

        let route_work_fact = route_facts
            .next()
            .await
            .expect("route work fact")
            .expect("fact ok");
        assert_eq!(route_work_fact.kind, "work.list_routes");

        let routes_loaded = routes
            .complete_work_json(
                route_load_task_id,
                serde_json::to_string(&RouteOpsReply::RoutesLoaded {
                    catalog: RouteCatalogSnapshot {
                        generation: 7,
                        direct_enabled: true,
                        active_leases: 0,
                        queued_leases: 0,
                        closed: false,
                        candidate_pending: false,
                        failure: None,
                        subscriptions: Vec::new(),
                        nodes: vec![trove_ui::RouteNodeDisplay {
                            id: "edge-1".into(),
                            name: "Edge 1".into(),
                            enabled: false,
                            subscription_id: "feed-1".into(),
                        }],
                        pools: Vec::new(),
                    },
                    provider_overrides: None,
                    frozen_active_routes: None,
                })
                .unwrap(),
            )
            .await
            .expect("complete RoutesLoaded");
        assert_eq!(routes_loaded.generation, 7);
        let routes_snap1: serde_json::Value = serde_json::from_str(&routes_loaded.json).unwrap();
        assert_eq!(routes_snap1["catalog"]["generation"], "7");
        assert_eq!(routes.pending_work_json().unwrap(), "[]");

        // 3. Grant management authorization -> live `Some(true)` sessions promote to `can_manage == true`,
        //    while explicit `Some(false)` read-only opt-in sessions remain `can_manage == false`.
        app.set_management_authorization(true, false, Some("nas-1".into()))
            .await
            .expect("set_management_authorization");

        let subs_snap_auth: serde_json::Value =
            serde_json::from_str(&subs.snapshot().unwrap().json).unwrap();
        assert_eq!(subs_snap_auth["can_manage"], true);
        let routes_snap_auth: serde_json::Value =
            serde_json::from_str(&routes.snapshot().unwrap().json).unwrap();
        assert_eq!(routes_snap_auth["can_manage"], true);

        let subs_ro_snap: serde_json::Value =
            serde_json::from_str(&subs_ro_opt_in.snapshot().unwrap().json).unwrap();
        assert_eq!(subs_ro_snap["can_manage"], false);
        let routes_ro_snap: serde_json::Value =
            serde_json::from_str(&routes_ro_opt_in.snapshot().unwrap().json).unwrap();
        assert_eq!(routes_ro_snap["can_manage"], false);

        // Authorized mutating intents succeed and emit host directives.
        subs.dispatch_json(toggle_intent.clone())
            .await
            .expect("authorized ToggleEnabled");
        let sub_mut_pending: Vec<serde_json::Value> =
            serde_json::from_str(&subs.pending_work_json().unwrap()).unwrap();
        assert_eq!(sub_mut_pending.len(), 1);
        assert_eq!(
            sub_mut_pending[0]["work"]["kind"],
            "set_subscription_enabled"
        );

        routes
            .dispatch_json(enable_node_intent.clone())
            .await
            .expect("authorized EnableRouteNode");
        let route_mut_pending: Vec<serde_json::Value> =
            serde_json::from_str(&routes.pending_work_json().unwrap()).unwrap();
        assert_eq!(route_mut_pending.len(), 1);
        assert_eq!(route_mut_pending[0]["work"]["kind"], "enable_node");
        let enable_task_id = trove_ui::u64_decimal_serde::parse_canonical_u64(
            route_mut_pending[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();
        let claimed_enable: Vec<serde_json::Value> =
            serde_json::from_str(&routes.take_pending_work_json().await.unwrap()).unwrap();
        assert_eq!(claimed_enable.len(), 1);
        assert_eq!(
            trove_ui::u64_decimal_serde::parse_canonical_u64(
                claimed_enable[0]["task_id"].as_str().unwrap()
            )
            .unwrap(),
            enable_task_id
        );

        routes
            .complete_work_json(
                enable_task_id,
                serde_json::to_string(&RouteOpsReply::MutationSucceeded {
                    subscription_id: None,
                })
                .unwrap(),
            )
            .await
            .expect("complete MutationSucceeded");
        let followup_pending: Vec<serde_json::Value> =
            serde_json::from_str(&routes.pending_work_json().unwrap()).unwrap();
        assert_eq!(followup_pending.len(), 1);
        assert_eq!(followup_pending[0]["work"]["kind"], "list_routes");

        // 4. Read-only ceiling immediately downgrades live sessions AND forces new sessions to `can_manage == false`.
        app.set_read_only_ceiling(true)
            .await
            .expect("set_read_only_ceiling(true)");
        let subs_snap_ro: serde_json::Value =
            serde_json::from_str(&subs.snapshot().unwrap().json).unwrap();
        assert_eq!(subs_snap_ro["can_manage"], false);
        let routes_snap_ro: serde_json::Value =
            serde_json::from_str(&routes.snapshot().unwrap().json).unwrap();
        assert_eq!(routes_snap_ro["can_manage"], false);

        assert!(matches!(
            subs.dispatch_json(toggle_intent).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(matches!(
            routes.dispatch_json(enable_node_intent).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));

        let subs_while_ro = app
            .open_subscriptions(None, Some(true))
            .expect("open_subscriptions while read-only");
        let routes_while_ro = app
            .open_routes(None, Some(true))
            .expect("open_routes while read-only");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&subs_while_ro.snapshot().unwrap().json)
                .unwrap()["can_manage"],
            false
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_while_ro.snapshot().unwrap().json)
                .unwrap()["can_manage"],
            false
        );

        // 5. `begin_close()` + idempotent `close()` on explicit sessions.
        let sub_begin = subs.begin_close().await.expect("subs begin_close");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&sub_begin.json).unwrap()["closed"],
            true
        );
        let sub_close_1 = subs.close().await;
        let sub_close_2 = subs.close().await;
        assert!(sub_close_1.clean);
        assert_eq!(sub_close_1, sub_close_2);
        assert!(matches!(subs.snapshot(), Err(UiFfiError::Closed)));
        assert!(matches!(subs.pending_work_json(), Err(UiFfiError::Closed)));
        assert!(matches!(
            subs.take_pending_work_json().await,
            Err(UiFfiError::Closed)
        ));

        let route_begin = routes.begin_close().await.expect("routes begin_close");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&route_begin.json).unwrap()["closed"],
            true
        );
        let route_close_1 = routes.close().await;
        let route_close_2 = routes.close().await;
        assert!(route_close_1.clean);
        assert_eq!(route_close_1, route_close_2);
        assert!(matches!(routes.snapshot(), Err(UiFfiError::Closed)));
        assert!(matches!(
            routes.pending_work_json(),
            Err(UiFfiError::Closed)
        ));
        assert!(matches!(
            routes.take_pending_work_json().await,
            Err(UiFfiError::Closed)
        ));

        // 6. `TroveUiApp::close()` automatically drains remaining registered sessions.
        let app_close = app.close().await;
        assert!(app_close.clean, "app close must be clean: {app_close:?}");
        assert!(matches!(subs_ro_opt_in.snapshot(), Err(UiFfiError::Closed)));
        assert!(matches!(
            routes_ro_opt_in.snapshot(),
            Err(UiFfiError::Closed)
        ));
        assert!(matches!(subs_while_ro.snapshot(), Err(UiFfiError::Closed)));
        assert!(matches!(
            routes_while_ro.snapshot(),
            Err(UiFfiError::Closed)
        ));
        assert!(matches!(
            app.open_subscriptions(None, None),
            Err(UiFfiError::Closed)
        ));
        assert!(matches!(
            app.open_routes(None, None),
            Err(UiFfiError::Closed)
        ));

        drop(sub_facts);
        drop(route_facts);
        let lib_close = lib.close().await;
        assert_eq!(lib_close.first_error, None);
    }

    #[cfg(all(unix, feature = "owned-byte-bindings"))]
    #[tokio::test]
    async fn media_stage_active_media_supports_owned_byte_reads() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("media-lib");
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).expect("staging dir");

        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-m".into())
                .await
                .expect("initialize_local");
        let host = lib.native_host().expect("local library has native host");

        let payload = b"electron-range-streaming-owned-byte-bindings-fixture-0123456789".to_vec();
        let fixture_path = staging.join("sample.bin");
        std::fs::write(&fixture_path, &payload).expect("write fixture");
        let manifest = host
            .files()
            .owner()
            .files()
            .expect("file store")
            .import_file(fixture_path)
            .await
            .expect("import_file");

        let (core_lib, independent_client) = lib.core_library();
        let created = core_lib
            .apply(
                "unit:owned-bytes:1".into(),
                None,
                vec![trove_core::library::ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: trove_core::library::ItemContentKind::File,
                    types: vec![trove_core::library::catalog::FILE_TYPE.to_owned()],
                    title: "sample.bin".into(),
                    properties: trove_core::library::ItemProperties::new(),
                    file: Some(trove_core::library::ItemFile {
                        hash: manifest.hash.clone(),
                        size: manifest.size,
                        media_type: "application/octet-stream".into(),
                    }),
                }],
            )
            .await
            .expect("create file item");
        let file_id = created.created_items["f"].clone();
        host.files()
            .owner()
            .item_mark_local_ready(core_lib.space(), file_id.clone())
            .await
            .expect("mark local ready");
        if let Some(client) = independent_client {
            client.close().await;
        }

        let app = TroveUiApp::from_library(lib.clone(), "node-media".into(), None)
            .expect("TroveUiApp::from_library");
        let stage = app
            .open_media_stage("pane-electron-1".into())
            .expect("open_media_stage");
        let mut states = stage.states();
        stage
            .dispatch_json(
                serde_json::to_string(&MediaStageIntent::OpenTarget {
                    target: MediaOpenTarget {
                        session_id: "sess-owned-bytes".into(),
                        query_generation: 1,
                        row_id: file_id.clone(),
                        work_id: None,
                        artifact_id: None,
                        file_id: file_id.clone(),
                        binding_id: None,
                        media_kind: MediaItemKind::Other,
                        title: "sample.bin".into(),
                        expected_hash: manifest.hash.clone(),
                        expected_size: manifest.size,
                        alias_occurrence: None,
                    },
                })
                .unwrap(),
            )
            .await
            .expect("OpenTarget");

        let active = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = states.next().await {
                let env = item.expect("stage state");
                let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
                if val["active_media_generation"].as_str().is_some()
                    && let Some(media) = stage.active_media()
                {
                    return media;
                }
            }
            panic!("media stage stream ended before active_media became ready");
        })
        .await
        .expect("timed out waiting for active_media");

        let media_session = active.media();
        let media_gen = media_session.snapshot().generation;
        let read_task = media_session
            .read_at(media_gen, 9, 15, crate::WorkPriority::Visible)
            .expect("read_at");
        let buf = read_task.wait().await.expect("wait read task");
        let owned_bytes = buf.copy_bytes().expect("copy_bytes");
        drop(buf);
        assert_eq!(owned_bytes, &payload[9..24]);

        drop(active);
        drop(media_session);
        // Close stage cleanly via event-driven UiTaskRef host completions + acknowledgements (zero sleep).
        let stage_ref = stage.clone();
        let mut close_handle = tokio::spawn(async move { stage_ref.close().await });
        let stage_report = loop {
            if let Ok(pending_raw) = stage.pending_work_json() {
                let pending: Vec<serde_json::Value> = serde_json::from_str(&pending_raw).unwrap();
                for item in pending {
                    let task = UiTaskRef {
                        instance_id: item["instance_id"].as_str().unwrap().to_owned(),
                        session_id: item["session_id"].as_str().unwrap().to_owned(),
                        generation: trove_ui::u64_decimal_serde::parse_canonical_u64(
                            item["generation"].as_str().unwrap(),
                        )
                        .unwrap(),
                        task_id: trove_ui::u64_decimal_serde::parse_canonical_u64(
                            item["task_id"].as_str().unwrap(),
                        )
                        .unwrap(),
                    };
                    let kind = item["work"]["kind"].as_str().unwrap_or_default();
                    let reply = match kind {
                        "stop_audio" => MediaStageReply::AudioStopped { error: None },
                        "release_surfaces" => MediaStageReply::SurfacesReleased { error: None },
                        "await_backend_close" => MediaStageReply::BackendClosed {
                            acknowledged: true,
                            error: None,
                        },
                        _ => continue,
                    };
                    if let Ok(result) = stage
                        .complete_work_json(task.clone(), serde_json::to_string(&reply).unwrap())
                        .await
                    {
                        for unack in result.state.unacknowledged {
                            let _ = stage.acknowledge_work(unack);
                        }
                        let _ = stage.acknowledge_work(task);
                    }
                }
            }
            tokio::select! {
                biased;
                res = &mut close_handle => break res.unwrap(),
                next = states.next() => {
                    if next.is_none() {
                        break close_handle.await.unwrap();
                    }
                }
            }
        };
        drop(states);
        assert!(
            stage_report.clean,
            "stage close report must be clean: {stage_report:?}"
        );
        let app_report = app.close().await;
        assert!(app_report.clean, "app close: {app_report:?}");
        let lib_close = lib.close().await;
        assert_eq!(lib_close.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn routes_write_only_url_and_import_content_never_leak_in_observable_surfaces() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("routes-secret-lib");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-sec".into())
                .await
                .expect("initialize_local");
        let app = TroveUiApp::from_library(lib.clone(), "node-a".into(), None)
            .expect("TroveUiApp::from_library");
        let routes = app
            .open_routes(Some("node-a".into()), Some(true))
            .expect("open_routes");

        let mut states = routes.states();
        let mut facts = routes.facts();
        // Consume initial snapshot from states stream.
        let _ = states.next().await.expect("initial state").expect("ok");

        let secret_sub_url = "https://secret-feed.example.invalid/sub?token=ultra-secret-url-999";
        let secret_import_url = "https://secret-import.example.invalid/auth=secret-import-888";
        let secret_payload = b"SECRET-ROUTE-IMPORT-CONTENT-777".to_vec();

        let env_sub = routes
            .dispatch_json(
                serde_json::to_string(&RouteOpsIntent::SubscribeRouteFeed {
                    subscription_id: "feed-1".into(),
                    url: secret_sub_url.into(),
                    first_port: 10800,
                    fetch_route: RouteChoiceValue::Direct,
                })
                .unwrap(),
            )
            .await
            .expect("SubscribeRouteFeed");
        let state_sub = states.next().await.expect("state_sub").expect("ok");
        let fact_sub = facts.next().await.expect("fact_sub").expect("ok");

        let env_imp = routes
            .dispatch_json(
                serde_json::to_string(&RouteOpsIntent::ImportRouteFeed {
                    subscription_id: "feed-2".into(),
                    url: secret_import_url.into(),
                    content: secret_payload.clone(),
                    first_port: 10900,
                })
                .unwrap(),
            )
            .await
            .expect("ImportRouteFeed");
        let state_imp = states.next().await.expect("state_imp").expect("ok");
        let fact_imp = facts.next().await.expect("fact_imp").expect("ok");

        let snap_now = routes.snapshot().expect("snapshot").json;
        let pending_summary = routes.pending_work_json().expect("pending_work_json");
        let debug_dump = format!(
            "{:?} {:?}",
            routes.session.pending_meta_raw(),
            routes.r3_meta.authority.token(),
        );
        // R3 private vault guarantees Engine::pending().work is completely empty for sensitive work!
        assert_eq!(routes.session.pending_work_json().unwrap(), "[]");

        // NONE of the observable surfaces or Debug formatting may contain raw subscribe URL,
        // auth tokens, or import bytes!
        for surface in [
            env_sub.json.as_str(),
            state_sub.json.as_str(),
            fact_sub.json.as_str(),
            env_imp.json.as_str(),
            state_imp.json.as_str(),
            fact_imp.json.as_str(),
            snap_now.as_str(),
            pending_summary.as_str(),
            debug_dump.as_str(),
        ] {
            assert!(
                !surface.contains("ultra-secret-url-999")
                    && !surface.contains("secret-feed.example.invalid"),
                "subscribe URL leaked in observable surface: {surface}"
            );
            assert!(
                !surface.contains("secret-import-888")
                    && !surface.contains("secret-import.example.invalid"),
                "import URL leaked in observable surface: {surface}"
            );
            assert!(
                !surface.contains("SECRET-ROUTE-IMPORT-CONTENT-777")
                    && !surface.contains("[83,69,67,82,69,84"),
                "import content leaked in observable surface: {surface}"
            );
        }
        assert!(
            debug_dump.contains("<redacted>"),
            "Debug representation of private payload must be explicitly redacted"
        );

        // Redacted metadata IS accurately exposed.
        let pending_val: Vec<serde_json::Value> = serde_json::from_str(&pending_summary).unwrap();
        assert_eq!(pending_val.len(), 2);
        assert_eq!(pending_val[0]["work"]["kind"], "subscribe_feed");
        assert_eq!(pending_val[0]["work"]["url_redacted"], true);
        assert_eq!(pending_val[1]["work"]["kind"], "import_feed");
        assert_eq!(pending_val[1]["work"]["url_redacted"], true);
        assert_eq!(
            pending_val[1]["work"]["content_bytes"],
            secret_payload.len()
        );

        // Authorized host claims executable payloads strictly ONCE via `take_pending_work_json()`.
        let claimed: Vec<serde_json::Value> =
            serde_json::from_str(&routes.take_pending_work_json().await.expect("take work"))
                .unwrap();
        assert_eq!(claimed.len(), 2);
        assert_eq!(claimed[0]["work"]["url"], secret_sub_url);
        assert_eq!(claimed[1]["work"]["url"], secret_import_url);
        let claimed_bytes: Vec<u8> =
            serde_json::from_value(claimed[1]["work"]["content"].clone()).unwrap();
        assert_eq!(claimed_bytes, secret_payload);

        // Second claim returns empty array (one-shot delivery).
        assert_eq!(routes.take_pending_work_json().await.unwrap(), "[]");

        // Snapshot after claim shows `state == "claimed"` and STILL zero secrets.
        let post_claim_snap = routes.snapshot().unwrap().json;
        assert!(!post_claim_snap.contains("ultra-secret-url-999"));
        assert!(!post_claim_snap.contains("secret-import-888"));
        let post_claim_val: serde_json::Value = serde_json::from_str(&post_claim_snap).unwrap();
        assert_eq!(post_claim_val["pending_work"][0]["state"], "claimed");
        assert_eq!(post_claim_val["pending_work"][1]["state"], "claimed");

        // Complete both tasks and verify clean close.
        for item in claimed {
            let tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
                item["task_id"].as_str().unwrap(),
            )
            .unwrap();
            let sub_id = item["work"]["subscription_id"].as_str().unwrap().to_owned();
            routes
                .complete_work_json(
                    tid,
                    serde_json::to_string(&RouteOpsReply::MutationSucceeded {
                        subscription_id: Some(sub_id),
                    })
                    .unwrap(),
                )
                .await
                .expect("complete claimed feed mutation");
        }
        drop(states);
        drop(facts);
        assert!(routes.close().await.clean);
        assert!(app.close().await.clean);
        assert_eq!(lib.close().await.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn management_authorization_is_target_node_bound_and_blocks_retargeting() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("target-bound-lib");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-auth".into())
                .await
                .expect("initialize_local");
        // Local library authorizes ONLY "node-a".
        let app = TroveUiApp::from_library(lib.clone(), "node-a".into(), None)
            .expect("TroveUiApp::from_library");

        // (a) Opening sessions targeting unauthorized "node-b" while only "node-a" is authorized
        //     MUST initialize fail-closed (`can_manage == false`) and reject write intents.
        let subs_b = app
            .open_subscriptions(Some("node-b".into()), Some(true))
            .expect("open_subscriptions node-b");
        let routes_b = app
            .open_routes(Some("node-b".into()), Some(true))
            .expect("open_routes node-b");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&subs_b.snapshot().unwrap().json).unwrap()["can_manage"],
            false
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_b.snapshot().unwrap().json).unwrap()
                ["can_manage"],
            false
        );
        let enable_node_json = serde_json::to_string(&RouteOpsIntent::EnableRouteNode {
            node_id: "edge-1".into(),
            enabled: true,
        })
        .unwrap();
        let toggle_sub_json = serde_json::to_string(&SubscriptionOpsIntent::ToggleEnabled {
            command_id: "cmd-b".into(),
            subscription_id: "sub-1".into(),
            enabled: false,
            clear_credential_pause: false,
        })
        .unwrap();
        assert!(matches!(
            routes_b.dispatch_json(enable_node_json.clone()).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(matches!(
            subs_b.dispatch_json(toggle_sub_json.clone()).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert_eq!(routes_b.pending_work_json().unwrap(), "[]");
        assert_eq!(subs_b.pending_work_json().unwrap(), "[]");

        // Sessions targeting authorized "node-a" succeed.
        let subs_a = app
            .open_subscriptions(Some("node-a".into()), Some(true))
            .expect("open_subscriptions node-a");
        let routes_a = app
            .open_routes(Some("node-a".into()), Some(true))
            .expect("open_routes node-a");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&subs_a.snapshot().unwrap().json).unwrap()["can_manage"],
            true
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_a.snapshot().unwrap().json).unwrap()
                ["can_manage"],
            true
        );

        // (b) External `SetNodeId` retargeting MUST fail closed on both sessions.
        assert!(matches!(
            subs_a
                .dispatch_json(
                    serde_json::to_string(&SubscriptionOpsIntent::SetNodeId {
                        node_id: "node-b".into(),
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(matches!(
            routes_a
                .dispatch_json(
                    serde_json::to_string(&RouteOpsIntent::SetNodeId {
                        node_id: "node-b".into(),
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&subs_a.snapshot().unwrap().json).unwrap()["node_id"],
            "node-a"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_a.snapshot().unwrap().json).unwrap()
                ["node_id"],
            "node-a"
        );

        // Host reply `ProviderGroupsLoaded` with mismatched node_id MUST also be rejected.
        subs_a
            .dispatch_json(
                serde_json::to_string(&SubscriptionOpsIntent::LoadProviderGroups).unwrap(),
            )
            .await
            .expect("LoadProviderGroups");
        let claimed_load: Vec<serde_json::Value> =
            serde_json::from_str(&subs_a.take_pending_work_json().await.unwrap()).unwrap();
        let load_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            claimed_load[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();
        assert!(matches!(
            subs_a
                .complete_work_json(
                    load_tid,
                    serde_json::to_string(&SubscriptionOpsReply::ProviderGroupsLoaded {
                        node_id: Some("node-b".into()),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        subs_a
            .complete_work_json(
                load_tid,
                serde_json::to_string(&SubscriptionOpsReply::ProviderGroupsLoaded {
                    node_id: Some("node-a".into()),
                    groups: Vec::new(),
                })
                .unwrap(),
            )
            .await
            .expect("matching node_id completes cleanly");

        // (c) Switching authorized target from "node-a" to "node-b" IMMEDIATELY revokes old session A
        //     and emits `authorization_revoked` fact, while newly opened session B is authorized!
        let mut facts_a = routes_a.facts();
        app.set_management_authorization(false, true, Some("node-b".into()))
            .await
            .expect("switch management target to node-b");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&subs_a.snapshot().unwrap().json).unwrap()["can_manage"],
            false
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_a.snapshot().unwrap().json).unwrap()
                ["can_manage"],
            false
        );
        let revoked_fact = facts_a.next().await.expect("revoked fact").expect("ok");
        assert_eq!(revoked_fact.kind, "authorization_revoked");
        assert!(matches!(
            routes_a.dispatch_json(enable_node_json.clone()).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(matches!(
            subs_a.dispatch_json(toggle_sub_json.clone()).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));

        // Fresh session targeting "node-b" is authorized now!
        let routes_b2 = app
            .open_routes(Some("node-b".into()), Some(true))
            .expect("open_routes node-b after switch");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_b2.snapshot().unwrap().json).unwrap()
                ["can_manage"],
            true
        );

        // Switching back to "node-a" does NOT silently resurrect retarget-revoked old session A.
        app.set_management_authorization(true, false, Some("node-a".into()))
            .await
            .expect("switch back to node-a");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_a.snapshot().unwrap().json).unwrap()
                ["can_manage"],
            false
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_b2.snapshot().unwrap().json).unwrap()
                ["can_manage"],
            false
        );
        // Fresh session for "node-a" is authorized.
        let routes_a2 = app
            .open_routes(Some("node-a".into()), Some(true))
            .expect("fresh routes_a2");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&routes_a2.snapshot().unwrap().json).unwrap()
                ["can_manage"],
            true
        );

        drop(facts_a);
        assert!(app.close().await.clean);
        assert_eq!(lib.close().await.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn revocation_and_close_cancel_pending_writes_and_enforce_honest_drain() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("revoke-close-lib");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-drain".into())
                .await
                .expect("initialize_local");
        let app = TroveUiApp::from_library(lib.clone(), "node-a".into(), None)
            .expect("TroveUiApp::from_library");

        // 1. Queued (unclaimed) write tasks are immediately cancelled on revocation/read-only ceiling,
        //    cannot be claimed via `take_pending_work_json()`, and emit `work.cancel_task`.
        let subs = app
            .open_subscriptions(Some("node-a".into()), Some(true))
            .expect("open subs");
        let routes = app
            .open_routes(Some("node-a".into()), Some(true))
            .expect("open routes");
        let mut sub_facts = subs.facts();
        let mut route_facts = routes.facts();

        subs.dispatch_json(
            serde_json::to_string(&SubscriptionOpsIntent::ToggleEnabled {
                command_id: "cmd-q1".into(),
                subscription_id: "sub-q1".into(),
                enabled: false,
                clear_credential_pause: false,
            })
            .unwrap(),
        )
        .await
        .expect("enqueue ToggleEnabled");
        let sub_enq_fact = sub_facts.next().await.unwrap().unwrap();
        assert_eq!(sub_enq_fact.kind, "work.set_subscription_enabled");
        let sub_q_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            serde_json::from_str::<serde_json::Value>(&sub_enq_fact.json).unwrap()["task_id"]
                .as_str()
                .unwrap(),
        )
        .unwrap();

        routes
            .dispatch_json(
                serde_json::to_string(&RouteOpsIntent::SubscribeRouteFeed {
                    subscription_id: "feed-q1".into(),
                    url: "https://secret.example.invalid/token=must-wipe".into(),
                    first_port: 11000,
                    fetch_route: RouteChoiceValue::Direct,
                })
                .unwrap(),
            )
            .await
            .expect("enqueue SubscribeRouteFeed");
        let route_enq_fact = route_facts.next().await.unwrap().unwrap();
        assert_eq!(route_enq_fact.kind, "work.subscribe_feed");
        let route_q_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            serde_json::from_str::<serde_json::Value>(&route_enq_fact.json).unwrap()["task_id"]
                .as_str()
                .unwrap(),
        )
        .unwrap();

        // Enable read-only ceiling BEFORE host claims either write task!
        app.set_read_only_ceiling(true)
            .await
            .expect("set_read_only_ceiling(true)");

        // Unclaimed write tasks MUST NOT be claimable anymore!
        assert_eq!(subs.take_pending_work_json().await.unwrap(), "[]");
        assert_eq!(routes.take_pending_work_json().await.unwrap(), "[]");
        assert_eq!(subs.pending_work_json().unwrap(), "[]");
        assert_eq!(routes.pending_work_json().unwrap(), "[]");

        let sub_cancel_fact = sub_facts.next().await.unwrap().unwrap();
        assert_eq!(sub_cancel_fact.kind, "work.cancel_task");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&sub_cancel_fact.json).unwrap()["task_id"],
            sub_q_tid.to_string()
        );

        let route_cancel_fact = route_facts.next().await.unwrap().unwrap();
        assert_eq!(route_cancel_fact.kind, "work.cancel_task");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&route_cancel_fact.json).unwrap()["task_id"],
            route_q_tid.to_string()
        );

        // 2. Claimed irreversible writes are explicitly tracked as `in_flight_irreversible` on
        //    revocation (NOT silently dropped), and `close()` emits `work.cancel_task` for ALL
        //    pending write tasks and refuses `clean: true` until terminal settlement!
        app.set_read_only_ceiling(false)
            .await
            .expect("lift read-only ceiling");

        // 2a. Unsettled claimed write task on Routes blocks `close()` indefinitely while the
        //     handle is alive (retaining the ack channel) and resolves `clean: true` ONLY after
        //     explicit host acknowledgement (zero sleeps, deterministic future-pending proof!).
        let routes_stuck = app
            .open_routes(Some("node-a".into()), Some(true))
            .expect("open routes_stuck");
        let mut stuck_facts = routes_stuck.facts();
        routes_stuck
            .dispatch_json(
                serde_json::to_string(&RouteOpsIntent::EnableRouteNode {
                    node_id: "edge-stuck".into(),
                    enabled: true,
                })
                .unwrap(),
            )
            .await
            .expect("EnableRouteNode stuck");
        let _ = stuck_facts.next().await.unwrap().unwrap();
        let claimed_stuck: Vec<serde_json::Value> =
            serde_json::from_str(&routes_stuck.take_pending_work_json().await.unwrap()).unwrap();
        assert_eq!(claimed_stuck.len(), 1);
        let stuck_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            claimed_stuck[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();

        // Trigger read-only ceiling while claimed write is in-flight -> tracked as `in_flight_irreversible`!
        app.set_read_only_ceiling(true)
            .await
            .expect("revoke during claimed write");
        let irrev_fact = stuck_facts.next().await.unwrap().unwrap();
        assert_eq!(irrev_fact.kind, "work.in_flight_irreversible");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&irrev_fact.json).unwrap()["task_id"],
            stuck_tid.to_string()
        );
        let stuck_pending: Vec<serde_json::Value> =
            serde_json::from_str(&routes_stuck.pending_work_json().unwrap()).unwrap();
        assert_eq!(stuck_pending.len(), 1);
        assert_eq!(stuck_pending[0]["state"], "in_flight_irreversible");

        // Start `close()` while claimed task is unsettled: it MUST emit `work.cancel_task` AND
        // stay Pending until host acknowledges cancellation (never abandoning claimed work!).
        let mut stuck_close_fut = Box::pin(routes_stuck.close());
        let mut saw_stuck_cancel = false;
        while !saw_stuck_cancel {
            tokio::select! {
                biased;
                report = &mut stuck_close_fut => {
                    panic!("routes close resolved before claimed task {stuck_tid} settled: {report:?}");
                }
                ev = stuck_facts.next() => {
                    let ev = ev.expect("facts stream open").expect("fact ok");
                    if ev.kind == "work.cancel_task"
                        && serde_json::from_str::<serde_json::Value>(&ev.json).unwrap()["task_id"]
                            == stuck_tid.to_string()
                    {
                        saw_stuck_cancel = true;
                    }
                }
            }
        }
        // Deterministically prove `close()` remains Pending while task is unacknowledged.
        for _ in 0..8 {
            tokio::task::yield_now().await;
            assert!(
                futures::poll!(&mut stuck_close_fut).is_pending(),
                "close() MUST remain Pending while claimed task {stuck_tid} is unacknowledged"
            );
        }
        // Retained acknowledgement channel still accepts host acknowledgement, releasing `close()`!
        routes_stuck
            .acknowledge_task_cancelled(stuck_tid)
            .await
            .expect("acknowledge_task_cancelled while close pending");
        let stuck_close = stuck_close_fut.await;
        assert!(
            stuck_close.clean,
            "routes close must succeed cleanly once claimed task is acknowledged: {stuck_close:?}"
        );
        drop(stuck_facts);
        drop(routes_stuck);

        // 2b. Claimed write task on Routes settled via `acknowledge_task_cancelled` after `begin_close()` -> `clean: true`!
        app.set_read_only_ceiling(false)
            .await
            .expect("lift read-only ceiling again");
        let routes_clean = app
            .open_routes(Some("node-a".into()), Some(true))
            .expect("open routes_clean");
        let mut clean_route_facts = routes_clean.facts();
        routes_clean
            .dispatch_json(
                serde_json::to_string(&RouteOpsIntent::EnableRouteNode {
                    node_id: "edge-clean".into(),
                    enabled: true,
                })
                .unwrap(),
            )
            .await
            .expect("EnableRouteNode clean");
        let _ = clean_route_facts.next().await.unwrap().unwrap();
        let claimed_clean: Vec<serde_json::Value> =
            serde_json::from_str(&routes_clean.take_pending_work_json().await.unwrap()).unwrap();
        let clean_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            claimed_clean[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();

        routes_clean.begin_close().await.expect("begin_close");
        let mut saw_write_cancel = false;
        while !saw_write_cancel {
            let ev = clean_route_facts.next().await.unwrap().unwrap();
            if ev.kind == "work.cancel_task"
                && serde_json::from_str::<serde_json::Value>(&ev.json).unwrap()["task_id"]
                    == clean_tid.to_string()
            {
                saw_write_cancel = true;
            }
        }

        let mut clean_close_fut = Box::pin(routes_clean.close());
        for _ in 0..8 {
            tokio::task::yield_now().await;
            assert!(
                futures::poll!(&mut clean_close_fut).is_pending(),
                "routes_clean.close() must remain Pending prior to acknowledge_task_cancelled"
            );
        }
        routes_clean
            .acknowledge_task_cancelled(clean_tid)
            .await
            .expect("acknowledge_task_cancelled");
        let clean_report = clean_close_fut.await;
        assert!(
            clean_report.clean,
            "settled routes close must be clean: {clean_report:?}"
        );
        drop(clean_route_facts);

        // 2c. Claimed write task on Subscriptions settled via `complete_work_json` during `close()` -> `clean: true`!
        let subs_clean = app
            .open_subscriptions(Some("node-a".into()), Some(true))
            .expect("open subs_clean");
        let mut clean_sub_facts = subs_clean.facts();
        subs_clean
            .dispatch_json(
                serde_json::to_string(&SubscriptionOpsIntent::ToggleEnabled {
                    command_id: "cmd-close-settle".into(),
                    subscription_id: "sub-close".into(),
                    enabled: true,
                    clear_credential_pause: false,
                })
                .unwrap(),
            )
            .await
            .expect("ToggleEnabled clean");
        let _ = clean_sub_facts.next().await.unwrap().unwrap();
        let claimed_sub: Vec<serde_json::Value> =
            serde_json::from_str(&subs_clean.take_pending_work_json().await.unwrap()).unwrap();
        let sub_clean_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            claimed_sub[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();

        subs_clean.begin_close().await.expect("subs begin_close");
        let mut saw_sub_cancel = false;
        while !saw_sub_cancel {
            let ev = clean_sub_facts.next().await.unwrap().unwrap();
            if ev.kind == "work.cancel_task"
                && serde_json::from_str::<serde_json::Value>(&ev.json).unwrap()["task_id"]
                    == sub_clean_tid.to_string()
            {
                saw_sub_cancel = true;
            }
        }

        let mut sub_close_fut = Box::pin(subs_clean.close());
        for _ in 0..8 {
            tokio::task::yield_now().await;
            assert!(
                futures::poll!(&mut sub_close_fut).is_pending(),
                "subs_clean.close() must remain Pending prior to complete_work_json"
            );
        }
        subs_clean
            .complete_work_json(
                sub_clean_tid,
                serde_json::to_string(&SubscriptionOpsReply::Failed {
                    provider_id: None,
                    error: UiError::cancelled(),
                })
                .unwrap(),
            )
            .await
            .expect("complete_work_json during close");
        let sub_clean_report = sub_close_fut.await;
        assert!(
            sub_clean_report.clean,
            "settled subscriptions close must be clean: {sub_clean_report:?}"
        );

        drop(clean_sub_facts);
        drop(sub_facts);
        drop(route_facts);
        assert!(subs.close().await.clean);
        assert!(routes.close().await.clean);
        assert!(app.close().await.clean);
        assert_eq!(lib.close().await.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn view_action_center_and_activity_dispatch_json_cannot_escalate_above_app_ceiling() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("ceiling-lib");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-ro".into())
                .await
                .expect("initialize_local");
        let app = TroveUiApp::from_library(lib.clone(), "node-ro".into(), None)
            .expect("TroveUiApp::from_library");

        // Enforce strict app-level read-only ceiling and disable management authorization.
        app.set_read_only_ceiling(true)
            .await
            .expect("set_read_only_ceiling(true)");
        app.set_management_authorization(false, false, None)
            .await
            .expect("disable management");

        let spec = app_builtin_views_with_refs(
            &AppBuiltinMountRefs::default(),
            CANONICAL_BUILTIN_SIMILAR_SEED.into(),
        )
        .into_iter()
        .find(|preset| preset.id == "recent_imports")
        .expect("recent_imports builtin preset")
        .spec;
        let view = app
            .open_view(
                "pane-ro".into(),
                "recent_imports".into(),
                Some(serde_json::to_string(&spec).unwrap()),
            )
            .await
            .expect("open_view");
        let ac = app
            .open_action_center()
            .await
            .expect("open_action_center");
        let activity = app.open_activity(None, Some(true)).expect("open_activity");
        let conn = app.open_connection().expect("open_connection");

        // 1. View dispatch_json & direct setters MUST NOT clear read_only_ceiling or grant write auth.
        let view_after_clear = view
            .dispatch_json(
                serde_json::to_string(&ViewIntent::SetReadOnlyCeiling { read_only: false })
                    .unwrap(),
            )
            .await
            .expect("dispatch SetReadOnlyCeiling(false)");
        let view_snap: serde_json::Value = serde_json::from_str(&view_after_clear.json).unwrap();
        assert_eq!(view_snap["read_only_ceiling"], true);

        let view_after_write = view
            .dispatch_json(
                serde_json::to_string(&ViewIntent::SetWriteAuthorization {
                    can_write_views: true,
                })
                .unwrap(),
            )
            .await
            .expect("dispatch SetWriteAuthorization(true)");
        let view_snap2: serde_json::Value = serde_json::from_str(&view_after_write.json).unwrap();
        assert_eq!(view_snap2["capabilities"]["can_edit_view"], false);
        assert_eq!(view_snap2["capabilities"]["can_rate"], false);
        assert_eq!(view_snap2["capabilities"]["can_rerandomize"], false);

        let view_direct_clear = view
            .set_read_only_ceiling(false)
            .await
            .expect("set_read_only_ceiling(false)");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&view_direct_clear.json).unwrap()["read_only_ceiling"],
            true
        );

        // 2. ActionCenter dispatch_json MUST NOT clear read_only_ceiling and MUST reject writes.
        let ac_after_clear = ac
            .dispatch_json(
                serde_json::to_string(&ActionIntent::SetReadOnlyCeiling { read_only: false })
                    .unwrap(),
            )
            .await
            .expect("dispatch ActionIntent::SetReadOnlyCeiling(false)");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&ac_after_clear.json).unwrap()["read_only_ceiling"],
            true
        );
        let rate_err = ac
            .dispatch_json(
                serde_json::to_string(&ActionIntent::RateWork {
                    command_id: "cmd-rate-blocked".into(),
                    work_id: "work-1".into(),
                    binding_id: None,
                    expected_version: None,
                    previous_rating100: None,
                    input: trove_ui::WorkRatingInput::Clear,
                    active_filter_may_exclude: false,
                })
                .unwrap(),
            )
            .await
            .expect_err("RateWork must fail closed under app read-only ceiling");
        assert!(matches!(rate_err, UiFfiError::PermissionDenied { .. }));

        // 3. Activity dispatch_json MUST NOT escalate can_control_jobs or retarget node_id.
        let act_after_escalate = activity
            .dispatch_json(
                serde_json::to_string(&ActivityIntent::SetManagementCapabilities {
                    can_control_jobs: true,
                })
                .unwrap(),
            )
            .await
            .expect("dispatch SetManagementCapabilities(true)");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&act_after_escalate.json).unwrap()["can_control_jobs"],
            false
        );
        let retarget_err = activity
            .dispatch_json(
                serde_json::to_string(&ActivityIntent::SetNodeId {
                    node_id: "spoofed-node".into(),
                })
                .unwrap(),
            )
            .await
            .expect_err("ActivityIntent::SetNodeId must be forbidden");
        assert!(matches!(retarget_err, UiFfiError::PermissionDenied { .. }));

        // 4. Connection UpdateCapabilities MUST clamp management escalation to false.
        let conn_after_escalate = conn
            .dispatch_json(
                serde_json::to_string(&ConnectionIntent::UpdateCapabilities {
                    capabilities: Capabilities {
                        local_library: true,
                        local_management: true,
                        remote_media: true,
                        remote_management: true,
                        search_ready: true,
                    },
                })
                .unwrap(),
            )
            .await
            .expect("dispatch UpdateCapabilities");
        let conn_snap: serde_json::Value = serde_json::from_str(&conn_after_escalate.json).unwrap();
        assert_eq!(conn_snap["capabilities"]["local_management"], false);
        assert_eq!(conn_snap["capabilities"]["remote_management"], false);

        // 5. Even after lifting read_only_ceiling, app.set_write_authorization(false) still clamps view.
        app.set_read_only_ceiling(false)
            .await
            .expect("lift read-only ceiling");
        app.set_write_authorization(false)
            .await
            .expect("disable view writes");
        let view_clamped_write = view
            .dispatch_json(
                serde_json::to_string(&ViewIntent::SetWriteAuthorization {
                    can_write_views: true,
                })
                .unwrap(),
            )
            .await
            .expect("clamped SetWriteAuthorization(true)");
        let clamped_snap: serde_json::Value =
            serde_json::from_str(&view_clamped_write.json).unwrap();
        assert_eq!(clamped_snap["capabilities"]["can_edit_view"], false);
        assert_eq!(clamped_snap["capabilities"]["can_rerandomize"], false);

        assert!(conn.close().await.clean);
        assert!(activity.close().await.clean);
        assert!(ac.close().await.clean);
        assert!(view.close().await.clean);
        assert!(app.close().await.clean);
        assert_eq!(lib.close().await.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn review_regressions_drop_drain_redaction_unclaimed_clock_activity_and_view_write_restore()
     {
        use std::sync::atomic::AtomicU64;

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("review-regressions-lib");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-review".into())
                .await
                .expect("initialize_local");
        let app = TroveUiApp::from_library(lib.clone(), "node-a".into(), None)
            .expect("TroveUiApp::from_library");

        // Finding #3: Underlying RouteOpsIntent/Work and SubscriptionOpsIntent/Work Debug are redacted,
        // malformed private JSON errors never echo secret strings, subscription summaries are allowlisted
        // (never serialize draft/config wholesale), and host error diagnostics are sanitized.
        let secret_url = "https://secret-sub.example.invalid/feed?token=secret-tok-42";
        let secret_body = b"RAW-SECRET-FEED-BODY-999".to_vec();
        let dbg_route_intent = format!(
            "{:?}",
            RouteOpsIntent::ImportRouteFeed {
                subscription_id: "sub-dbg".into(),
                url: secret_url.into(),
                content: secret_body.clone(),
                first_port: 12000,
            }
        );
        assert!(
            !dbg_route_intent.contains("secret-tok-42") && !dbg_route_intent.contains("RAW-SECRET")
        );
        assert!(dbg_route_intent.contains("<redacted>"));
        let dbg_route_work = format!(
            "{:?}",
            RouteOpsWork::ImportFeed {
                node_id: "node-a".into(),
                subscription_id: "sub-dbg".into(),
                url: secret_url.into(),
                content: secret_body,
                first_port: 12000,
            }
        );
        assert!(
            !dbg_route_work.contains("secret-tok-42") && !dbg_route_work.contains("RAW-SECRET")
        );
        assert!(dbg_route_work.contains("<redacted>"));

        let routes = app
            .open_routes(Some("node-a".into()), Some(true))
            .expect("open_routes");
        // Malformed private JSON MUST NOT echo offending secret tokens in UiFfiError!
        let bad_json_err = routes
            .dispatch_json(format!(
                r#"{{"kind":"subscribe_route_feed","subscription_id":"s1","url":"{secret_url}","first_port":"not-a-number"}}"#
            ))
            .await
            .expect_err("malformed private JSON must fail");
        let bad_err_str = bad_json_err.to_string();
        assert!(
            !bad_err_str.contains("secret-tok-42") && !bad_err_str.contains("not-a-number"),
            "redacted JSON error must never echo input strings: {bad_err_str}"
        );

        // Finding #7: Unclaimed, unknown, and replayed completions are rejected atomically.
        routes
            .dispatch_json(serde_json::to_string(&RouteOpsIntent::LoadRoutes).unwrap())
            .await
            .expect("LoadRoutes");
        let queued_routes: Vec<serde_json::Value> =
            serde_json::from_str(&routes.pending_work_json().unwrap()).unwrap();
        let queued_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            queued_routes[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();
        assert!(matches!(
            routes
                .complete_work_json(
                    queued_tid,
                    serde_json::to_string(&RouteOpsReply::Failed {
                        subscription_id: None,
                        error: UiError::unavailable("cannot complete before claim"),
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(matches!(
            routes
                .complete_work_json(
                    999_999,
                    serde_json::to_string(&RouteOpsReply::Failed {
                        subscription_id: None,
                        error: UiError::unavailable("unknown"),
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::NotFound { .. })
        ));
        // Claim and complete with leaky host error -> snapshot MUST sanitize the secret URL!
        let claimed = routes.take_pending_work_json().await.unwrap();
        let claimed_val: Vec<serde_json::Value> = serde_json::from_str(&claimed).unwrap();
        assert_eq!(claimed_val.len(), 1);
        let done_env = routes
            .complete_work_json(
                queued_tid,
                serde_json::to_string(&RouteOpsReply::Failed {
                    subscription_id: None,
                    error: UiError::unavailable(format!("fetch failed for {secret_url}")),
                })
                .unwrap(),
            )
            .await
            .expect("complete claimed task");
        // Finding #6 + #3: Returned envelope is already post-publish AND sanitized!
        let done_val: serde_json::Value = serde_json::from_str(&done_env.json).unwrap();
        assert_eq!(done_val["pending_work"].as_array().unwrap().len(), 0);
        assert!(
            !done_env.json.contains("secret-tok-42")
                && !done_env.json.contains("secret-sub.example.invalid"),
            "leaky host error must be sanitized: {}",
            done_env.json
        );
        // Replayed completion MUST be rejected with NotFound!
        assert!(matches!(
            routes
                .complete_work_json(
                    queued_tid,
                    serde_json::to_string(&RouteOpsReply::Failed {
                        subscription_id: None,
                        error: UiError::unavailable("replay"),
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::NotFound { .. })
        ));
        assert!(routes.close().await.clean);

        // Finding #3 (allowlisted subscription summaries + sanitized failure) & Finding #8 (trusted clock)
        let fake_clock = Arc::new(AtomicU64::new(1_000));
        let subs_base = app
            .open_subscriptions(Some("node-a".into()), Some(true))
            .expect("open_subscriptions");
        // Reject externally supplied PreviewClock!
        assert!(matches!(
            subs_base
                .dispatch_json(
                    serde_json::to_string(&SubscriptionOpsIntent::PreviewClock {
                        preview_id: "p1".into(),
                        expires_at_ms: 5_000,
                        sampled_unix_ms: Some(1),
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::InvalidInput { .. })
        ));
        // Sanitized subscription host failure + allowlisted summary check
        let subs_with_clock = Arc::new(TroveUiSubscriptions {
            session: subs_base.session.clone(),
            coordinator: subs_base.coordinator.clone(),
            bound_node_id: subs_base.bound_node_id.clone(),
            bound_authority: Mutex::new(
                *subs_base
                    .bound_authority
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()),
            ),
            requested_can_manage: subs_base.requested_can_manage,
            can_manage: subs_base.can_manage.clone(),
            revoked_by_retarget: AtomicBool::new(false),
            r3_meta: subs_base.r3_meta.clone(),
            closed_flag: subs_base.closed_flag.clone(),
            drain: subs_base.drain.clone(),
            clock: {
                let c = fake_clock.clone();
                Arc::new(move || Some(c.load(Ordering::Acquire)))
            },
        });
        // Seed provider group supporting paid sync (`prov-a`, `acct-a`) before requesting preview.
        subs_with_clock
            .dispatch_json(
                serde_json::to_string(&SubscriptionOpsIntent::LoadProviderGroups).unwrap(),
            )
            .await
            .expect("LoadProviderGroups");
        let claimed_groups: Vec<serde_json::Value> =
            serde_json::from_str(&subs_with_clock.take_pending_work_json().await.unwrap()).unwrap();
        let groups_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            claimed_groups[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();
        subs_with_clock
            .complete_work_json(
                groups_tid,
                serde_json::to_string(&SubscriptionOpsReply::ProviderGroupsLoaded {
                    node_id: Some("node-a".into()),
                    groups: vec![trove_ui::ProviderGroupState {
                        provider_id: "prov-a".into(),
                        label: "Provider A".into(),
                        plugin_available: true,
                        authorized: true,
                        unavailable_reason: None,
                        total_subscription_count: 0,
                        supports_paid_sync: true,
                        provider_route_override: None,
                        route_ready: true,
                        route_unavailable_reason: None,
                        accounts: vec![trove_ui::ProviderAccountOption {
                            account_id: "acct-a".into(),
                            provider: "prov-a".into(),
                            label: "Account A".into(),
                            enabled: true,
                            credential_ready: true,
                        }],
                        manifest_metadata: None,
                        entries: Vec::new(),
                        next_cursor: None,
                        has_more: false,
                        loading_page: false,
                    }],
                })
                .unwrap(),
            )
            .await
            .expect("complete ProviderGroupsLoaded");
        subs_with_clock
            .dispatch_json(
                serde_json::to_string(&SubscriptionOpsIntent::RequestPaidSyncPreview {
                    provider_id: "prov-a".into(),
                    account_id: "acct-a".into(),
                    route: RouteChoiceValue::Direct,
                })
                .unwrap(),
            )
            .await
            .expect("RequestPaidSyncPreview");
        let claimed_prev: Vec<serde_json::Value> =
            serde_json::from_str(&subs_with_clock.take_pending_work_json().await.unwrap()).unwrap();
        let prev_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            claimed_prev[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();
        subs_with_clock
            .complete_work_json(
                prev_tid,
                serde_json::to_string(&SubscriptionOpsReply::PaidSyncPreviewLoaded {
                    sampled_unix_ms: Some(9_999_999), // Untrusted host timestamp MUST be overwritten!
                    preview: Box::new(trove_ui::PaidSyncPreviewState {
                        preview_id: "prev-1".into(),
                        node_id: "node-a".into(),
                        workspace_id: "ws-review".into(),
                        provider: "prov-a".into(),
                        account_id: "acct-a".into(),
                        batch_id: "batch-1".into(),
                        rule_version: 1,
                        created_at_ms: 900,
                        expires_at_ms: 2_000,
                        complete: true,
                        is_expired: false,
                        can_apply_pause_missing: true,
                        incomplete_reason: None,
                        indeterminate_count: 0,
                        warnings: Vec::new(),
                        items: Vec::new(),
                        added_count: 0,
                        existing_count: 0,
                        conflict_count: 0,
                        may_pause_count: 0,
                        last_receipt: None,
                    }),
                })
                .unwrap(),
            )
            .await
            .expect("complete preview load");
        // Even with missing caller timestamp, trusted clock (1000 < 2000) allows ConfirmApplyPaidSync!
        subs_with_clock
            .dispatch_json(
                serde_json::to_string(&SubscriptionOpsIntent::ConfirmApplyPaidSync {
                    sampled_unix_ms: None,
                    command_id: "cmd-apply-1".into(),
                    preview_id: "prev-1".into(),
                    account_id: "acct-a".into(),
                    pause_missing: false,
                })
                .unwrap(),
            )
            .await
            .expect("ConfirmApplyPaidSync with trusted clock");
        // Advance trusted Rust clock past expiry BEFORE host claims ApplyPaidSync ->
        // Rust MUST settle PaidSyncExpiredBeforeSend and NEVER hand ApplyPaidSync to the host!
        fake_clock.store(2_500, Ordering::Release);
        let claimed_after_expiry: Vec<serde_json::Value> =
            serde_json::from_str(&subs_with_clock.take_pending_work_json().await.unwrap()).unwrap();
        assert!(
            claimed_after_expiry.is_empty(),
            "expired ApplyPaidSync MUST NOT be handed to host: {claimed_after_expiry:?}"
        );
        let expired_snap: serde_json::Value =
            serde_json::from_str(&subs_with_clock.snapshot().unwrap().json).unwrap();
        assert_eq!(expired_snap["paid_sync_preview"]["is_expired"], true);
        drop(subs_with_clock);
        assert!(subs_base.close().await.clean);

        // Finding #5: Activity job control is strictly target-node bound (no cross-node escalation!)
        let act_other = app
            .open_activity(Some("node-b".into()), Some(true))
            .expect("open_activity node-b");
        let act_other_snap: serde_json::Value =
            serde_json::from_str(&act_other.snapshot().unwrap().json).unwrap();
        assert_eq!(act_other_snap["can_control_jobs"], false);
        assert!(matches!(
            act_other.pause_job("job-1".into()).await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(matches!(
            act_other
                .dispatch_json(
                    serde_json::to_string(&ActivityIntent::CancelJob {
                        run_command_id: "job-1".into(),
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(act_other.close().await.clean);

        // Finding #9: Granting write authorization while read-only restores write capability when ceiling lifts!
        app.set_read_only_ceiling(true)
            .await
            .expect("set_read_only_ceiling(true)");
        app.set_write_authorization(false)
            .await
            .expect("set_write_authorization(false)");
        let spec = app_builtin_views_with_refs(
            &AppBuiltinMountRefs::default(),
            CANONICAL_BUILTIN_SIMILAR_SEED.into(),
        )
        .into_iter()
        .find(|preset| preset.id == "recent_imports")
        .unwrap()
        .spec;
        let view_restore = app
            .open_view(
                "pane-write-restore".into(),
                "recent_imports".into(),
                Some(serde_json::to_string(&spec).unwrap()),
            )
            .await
            .expect("open_view");
        // Grant write auth WHILE read-only ceiling is still active!
        app.set_write_authorization(true)
            .await
            .expect("grant write auth while read-only");
        let snap_while_ro: serde_json::Value =
            serde_json::from_str(&view_restore.snapshot().unwrap().json).unwrap();
        assert_eq!(snap_while_ro["capabilities"]["can_edit_view"], false);
        // Now lift read-only ceiling -> view MUST restore `can_edit_view == true`!
        app.set_read_only_ceiling(false)
            .await
            .expect("lift read-only ceiling");
        let snap_after_lift: serde_json::Value =
            serde_json::from_str(&view_restore.snapshot().unwrap().json).unwrap();
        assert_eq!(
            snap_after_lift["capabilities"]["can_edit_view"], true,
            "lifting read_only_ceiling must restore authorized write capability on live views"
        );
        assert!(view_restore.close().await.clean);

        // Finding #2: Dropping a session handle after claiming work CANNOT bypass app.close() drain!
        let routes_dropped = app
            .open_routes(Some("node-a".into()), Some(true))
            .expect("open routes_dropped");
        routes_dropped
            .dispatch_json(
                serde_json::to_string(&RouteOpsIntent::EnableRouteNode {
                    node_id: "edge-dropped".into(),
                    enabled: true,
                })
                .unwrap(),
            )
            .await
            .expect("EnableRouteNode dropped");
        let claimed_dropped: Vec<serde_json::Value> =
            serde_json::from_str(&routes_dropped.take_pending_work_json().await.unwrap()).unwrap();
        assert_eq!(claimed_dropped.len(), 1);
        // Drop the last handle WITHOUT calling close() or settling the claimed task!
        drop(routes_dropped);
        let app_report = app.close().await;
        assert!(
            !app_report.clean,
            "app.close() MUST NOT report clean when a dropped session left claimed work unsettled: {app_report:?}"
        );
        assert!(
            app_report
                .errors
                .iter()
                .any(|e| e.contains("unsettled claimed host task")),
            "expected explicit unsettled claimed host task error, got {app_report:?}"
        );
        assert_eq!(lib.close().await.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wave3a_coordinator_journal_column_prefs_portable_management_and_r3_r4_end_to_end() {
        use std::sync::Mutex as StdMutex;
        use trove_ui::{
            ActionCategory, FrozenActionTarget, JournalCommandStatus, ListColumnPreferences,
            ManagementTransportRequest, ManagementTransportResponse, OrdinaryJournalEntry,
            PendingSaveAsCommand, PendingSaveAsKey, WorkspaceIntent,
        };

        struct FakeForeignStorage {
            slots: StdMutex<BTreeMap<(String, String), String>>,
        }
        impl UiStoragePort for FakeForeignStorage {
            fn load(&self, namespace: String, key: String) -> Result<Option<String>, UiFfiError> {
                Ok(self.slots.lock().unwrap().get(&(namespace, key)).cloned())
            }
            fn save(
                &self,
                namespace: String,
                key: String,
                payload: Option<String>,
            ) -> Result<(), UiFfiError> {
                let mut guard = self.slots.lock().unwrap();
                match payload.filter(|s| !s.is_empty()) {
                    Some(v) => {
                        guard.insert((namespace, key), v);
                    }
                    None => {
                        guard.remove(&(namespace, key));
                    }
                }
                Ok(())
            }
            fn compare_and_swap(
                &self,
                namespace: String,
                key: String,
                expected: Option<String>,
                next: Option<String>,
            ) -> Result<bool, UiFfiError> {
                let mut guard = self.slots.lock().unwrap();
                let cur = guard.get(&(namespace.clone(), key.clone())).cloned();
                let exp = expected.filter(|s| !s.is_empty());
                if cur != exp {
                    return Ok(false);
                }
                match next.filter(|s| !s.is_empty()) {
                    Some(v) => {
                        guard.insert((namespace, key), v);
                    }
                    None => {
                        guard.remove(&(namespace, key));
                    }
                }
                Ok(true)
            }
        }

        struct FakeTransport;
        impl UiManagementTransportCallback for FakeTransport {
            fn transport_kind(&self) -> String {
                "web_worker_bridge".into()
            }
            fn execute_json(
                &self,
                request_json: String,
                _cancellation: Arc<crate::MediaReadCancellation>,
            ) -> BoxFuture<'_, Result<String, UiFfiError>> {
                Box::pin(async move {
                    let req: ManagementTransportRequest =
                        serde_json::from_str(&request_json).map_err(UiFfiError::invalid_json)?;
                    let resp = match req {
                        ManagementTransportRequest::Subscription { .. } => {
                            ManagementTransportResponse::Subscription {
                                reply: Box::new(SubscriptionOpsReply::ProviderGroupsLoaded {
                                    node_id: Some("node-w3a".into()),
                                    groups: Vec::new(),
                                }),
                            }
                        }
                        ManagementTransportRequest::Route { .. } => {
                            ManagementTransportResponse::Route {
                                reply: Box::new(RouteOpsReply::RoutesLoaded {
                                    catalog: RouteCatalogSnapshot::default(),
                                    provider_overrides: Some(BTreeMap::new()),
                                    frozen_active_routes: Some(BTreeMap::new()),
                                }),
                            }
                        }
                        ManagementTransportRequest::Activity { .. } => {
                            ManagementTransportResponse::Activity {
                                reply: Box::new(ActivityReply::JobsLoaded {
                                    jobs: Vec::new(),
                                    next_cursor: None,
                                    append: false,
                                }),
                            }
                        }
                    };
                    serde_json::to_string(&resp).map_err(UiFfiError::serialization)
                })
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("w3a-lib");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-w3a".into())
                .await
                .expect("initialize_local");
        let app = TroveUiApp::from_library(lib.clone(), "node-w3a".into(), None)
            .expect("TroveUiApp::from_library");
        app.set_management_authorization(true, false, Some("node-w3a".into()))
            .await
            .expect("set_management_authorization");

        // 1. Unified foreign UiStoragePort -> Sink 9b column preferences + Sink 10a dual-class journal
        let port = Arc::new(FakeForeignStorage {
            slots: StdMutex::new(BTreeMap::new()),
        });
        app.attach_storage_port(port.clone())
            .expect("attach_storage_port");
        let mut prefs = ListColumnPreferences::default();
        prefs.columns[0].width = 320.0;
        app.save_list_column_preferences_json(
            "view:recent_imports".into(),
            serde_json::to_string(&prefs).unwrap(),
        )
        .await
        .expect("save column prefs");
        let loaded_prefs_json = app
            .load_list_column_preferences_json("view:recent_imports".into())
            .await
            .expect("load column prefs")
            .expect("some prefs");
        let loaded_prefs: ListColumnPreferences = serde_json::from_str(&loaded_prefs_json).unwrap();
        assert_eq!(loaded_prefs.columns[0].width, 320.0);

        let journal = app
            .open_command_journal_with_port(port.clone())
            .expect("open_command_journal_with_port");
        let ordinary_entry = OrdinaryJournalEntry {
            command_id: "cmd-rate-99".into(),
            workspace_id: "ws-w3a".into(),
            category: ActionCategory::WorkWrite,
            action_key: "work.rate".into(),
            target_entity_id: "work-1".into(),
            frozen: FrozenActionTarget {
                target_entity_id: "work-1".into(),
                binding_id: None,
                expected_version: Some(vec![trove_core::ItemPeerVersion {
                    peer_id: u64::MAX,
                    counter: 3,
                }]),
                params: serde_json::json!({ "stars": 5 }),
                previous_rating100: None,
                active_filter_may_exclude: false,
            },
            idempotent_reconcilable: true,
            created_at_ms: 1000,
            status: JournalCommandStatus::Pending,
        };
        journal
            .record_ordinary_pending_json(serde_json::to_string(&ordinary_entry).unwrap())
            .await
            .expect("record ordinary pending");
        assert!(matches!(
            journal
                .record_ordinary_pending_json(serde_json::to_string(&ordinary_entry).unwrap())
                .await,
            Err(UiFfiError::Conflict { .. })
        ));
        let unknown_json = journal
            .mark_all_ordinary_unknown_json("ws-w3a".into())
            .await
            .expect("mark unknown");
        assert!(unknown_json.contains("unknown_awaiting_reconcile"));
        assert!(unknown_json.contains(&u64::MAX.to_string()));
        assert_eq!(
            journal
                .remove_ordinary_commands("ws-w3a".into(), vec!["cmd-rate-99".into()])
                .await
                .expect("remove ordinary"),
            1
        );

        let save_key = PendingSaveAsKey::new("ws-w3a", Some("view-orig".into()));
        let spec = app_builtin_views_with_refs(
            &AppBuiltinMountRefs::default(),
            CANONICAL_BUILTIN_SIMILAR_SEED.into(),
        )
        .into_iter()
        .next()
        .unwrap()
        .spec;
        let save_cmd = PendingSaveAsCommand {
            command_id: "cmd-save-as-77".into(),
            source_item_id: Some("view-orig".into()),
            new_name: "Saved Copy".into(),
            spec,
            awaiting_reconcile: false,
            reason: None,
        };
        let ticket_json = journal
            .prepare_save_as_checkpoint_json(
                "lib-w3a".into(),
                "tok-1".into(),
                serde_json::to_string(&save_key).unwrap(),
                serde_json::to_string(&save_cmd).unwrap(),
            )
            .await
            .expect("prepare save-as checkpoint");
        journal
            .commit_save_as_checkpoint_json(ticket_json)
            .await
            .expect("commit save-as checkpoint");
        let recovered = journal
            .find_save_as_by_command_id_json("lib-w3a".into(), "cmd-save-as-77".into())
            .await
            .expect("find save-as")
            .expect("recovered entry");
        assert!(recovered.contains("cmd-save-as-77"));
        assert!(
            journal
                .settle_save_as_command(
                    "lib-w3a".into(),
                    "ws-w3a".into(),
                    Some("view-orig".into()),
                    "cmd-save-as-77".into()
                )
                .await
                .expect("settle save-as")
        );

        // 2. TroveUiCoordinatorHandle (Sinks 1–5, 8, 9a + R2 CloseBarrier + R3 thumbnails)
        let coord = app
            .open_coordinator(None, None)
            .await
            .expect("open_coordinator");
        let reconcile_json = coord.reconcile_panes_json().await.expect("reconcile_panes");
        let reconcile_val: serde_json::Value = serde_json::from_str(&reconcile_json).unwrap();
        assert!(
            !reconcile_val["spawned_view_panes"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        let coord_snap: serde_json::Value =
            serde_json::from_str(&coord.snapshot_json().expect("coord snapshot")).unwrap();
        let active_pane = coord_snap["active_view_pane_ids"][0]
            .as_str()
            .unwrap()
            .to_owned();
        coord
            .report_pane_thumbnail_range(
                active_pane.clone(),
                0,
                4,
                2,
                serde_json::to_string(&trove_ui::ThumbnailDerivationKind::VideoPoster).unwrap(),
                serde_json::to_string(&trove_ui::ThumbnailPixelTier::Small).unwrap(),
            )
            .await
            .expect("report_pane_thumbnail_range");
        assert_eq!(coord.revoke_scoped_source("acct-1".into()).unwrap(), 0);
        let coord_close = coord.close().await;
        assert!(
            coord_close.clean,
            "coordinator close failed: {coord_close:?}"
        );

        // 3. TroveUiPortableManagement: BOTH R3 host-claim mode AND transport callback mode
        let pm_claim = app
            .open_portable_management(Some("node-w3a".into()))
            .expect("open_portable_management");
        assert_eq!(pm_claim.transport_kind(), "host_claim");
        let mut pm_updates = pm_claim.pending_updates_json("routes".into());
        pm_claim
            .dispatch_routes_json(
                serde_json::to_string(&RouteOpsIntent::SubscribeRouteFeed {
                    subscription_id: "feed-pm".into(),
                    url: "https://secret.example.invalid/tok=pm-secret".into(),
                    first_port: 12000,
                    fetch_route: RouteChoiceValue::Direct,
                })
                .unwrap(),
            )
            .await
            .expect("dispatch routes");
        let upd_ev = pm_updates.next().await.unwrap().expect("pending_update ok");
        assert!(
            !upd_ev.contains("pm-secret"),
            "R3 pending_updates leaked secret: {upd_ev}"
        );
        let claimed_routes = pm_claim
            .claim_ready_json("routes".into())
            .expect("claim routes");
        assert!(claimed_routes.contains("pm-secret"));
        let claimed_arr: Vec<serde_json::Value> = serde_json::from_str(&claimed_routes).unwrap();
        let tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            claimed_arr[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();
        pm_claim
            .complete_work_json(
                "routes".into(),
                tid,
                serde_json::to_string(&RouteOpsReply::MutationSucceeded {
                    subscription_id: Some("feed-pm".into()),
                })
                .unwrap(),
            )
            .await
            .expect("complete claimed route");
        drop(pm_updates);
        assert!(pm_claim.close().await.clean);

        let pm_transport = app
            .open_portable_management_with_transport(
                Some("node-w3a".into()),
                Arc::new(FakeTransport),
            )
            .expect("open_portable_management_with_transport");
        assert_eq!(pm_transport.transport_kind(), "web_worker_bridge");
        pm_transport
            .dispatch_routes_json(serde_json::to_string(&RouteOpsIntent::LoadRoutes).unwrap())
            .await
            .expect("transport LoadRoutes");
        assert!(pm_transport.close().await.clean);

        // 4. R3 Thumbnails tiered complete_and_acknowledge + batch ack & R4 Workspace debounce
        let thumbs = app.open_thumbnails().expect("open_thumbnails");
        let mut thumb_updates = thumbs.pending_updates_json();
        thumbs
            .dispatch_json(
                serde_json::to_string(&ThumbnailIntent::SetViewport {
                    viewport_id: "default".into(),
                    generation: 1,
                    visible: vec![trove_ui::ThumbnailRequest {
                        key: ThumbnailKey {
                            file_hash: "h1".into(),
                            derivation_kind: trove_ui::ThumbnailDerivationKind::VideoPoster,
                            pixel_tier: trove_ui::ThumbnailPixelTier::Small,
                        },
                        file_id: "f1".into(),
                        expected_size: 100,
                    }],
                    prefetch: Vec::new(),
                })
                .unwrap(),
            )
            .await
            .expect("SetViewport");
        let _ = thumb_updates
            .next()
            .await
            .unwrap()
            .expect("thumb update ok");
        let pending_t: Vec<serde_json::Value> =
            serde_json::from_str(&thumbs.pending_work_json().unwrap()).unwrap();
        assert_eq!(pending_t.len(), 1);
        let task_ref = UiTaskRef {
            instance_id: pending_t[0]["instance_id"].as_str().unwrap().into(),
            session_id: pending_t[0]["session_id"].as_str().unwrap().into(),
            generation: trove_ui::u64_decimal_serde::parse_canonical_u64(
                pending_t[0]["generation"].as_str().unwrap(),
            )
            .unwrap(),
            task_id: trove_ui::u64_decimal_serde::parse_canonical_u64(
                pending_t[0]["task_id"].as_str().unwrap(),
            )
            .unwrap(),
        };
        let auto_res = thumbs
            .complete_and_acknowledge_work_json(
                task_ref,
                serde_json::to_string(&ThumbnailReply::Decoded {
                    generation: 1,
                    key: ThumbnailKey {
                        file_hash: "h1".into(),
                        derivation_kind: trove_ui::ThumbnailDerivationKind::VideoPoster,
                        pixel_tier: trove_ui::ThumbnailPixelTier::Small,
                    },
                    lease_id: "lease-1".into(),
                    decoded_bytes: 1024,
                    cache_bytes: 512,
                })
                .unwrap(),
            )
            .await
            .expect("complete_and_acknowledge DecodeThumbnail");
        assert!(
            auto_res.state.unacknowledged.is_empty(),
            "non-lease DecodeThumbnail must auto-acknowledge in one round-trip"
        );
        // Now clear viewport to trigger `ReleaseLease` (`requires_two_phase_ack: true`),
        // proving R3 tiered completion preserves two-phase receipt until `acknowledge_work_batch`!
        thumbs
            .dispatch_json(
                serde_json::to_string(&ThumbnailIntent::SetViewport {
                    viewport_id: "default".into(),
                    generation: 2,
                    visible: Vec::new(),
                    prefetch: Vec::new(),
                })
                .unwrap(),
            )
            .await
            .expect("clear viewport");
        let pending_rel: Vec<serde_json::Value> =
            serde_json::from_str(&thumbs.pending_work_json().unwrap()).unwrap();
        assert_eq!(pending_rel.len(), 1);
        let rel_task = UiTaskRef {
            instance_id: pending_rel[0]["instance_id"].as_str().unwrap().into(),
            session_id: pending_rel[0]["session_id"].as_str().unwrap().into(),
            generation: trove_ui::u64_decimal_serde::parse_canonical_u64(
                pending_rel[0]["generation"].as_str().unwrap(),
            )
            .unwrap(),
            task_id: trove_ui::u64_decimal_serde::parse_canonical_u64(
                pending_rel[0]["task_id"].as_str().unwrap(),
            )
            .unwrap(),
        };
        let lease_res = thumbs
            .complete_and_acknowledge_work_json(
                rel_task.clone(),
                serde_json::to_string(&ThumbnailReply::LeaseReleased {
                    lease_id: "lease-1".into(),
                })
                .unwrap(),
            )
            .await
            .expect("complete ReleaseLease");
        assert_eq!(
            lease_res.state.unacknowledged,
            vec![rel_task.clone()],
            "two-phase lease task MUST remain unacknowledged until explicit acknowledge_work_batch"
        );
        assert_eq!(
            thumbs
                .acknowledge_work_batch(vec![rel_task])
                .expect("acknowledge_work_batch"),
            1
        );
        drop(thumb_updates);
        let thumb_close = thumbs.close().await;
        assert!(thumb_close.clean, "thumbs close failed: {thumb_close:?}");

        let ws = app.open_workspace(None).expect("open_workspace");
        ws.dispatch_json(
            serde_json::to_string(&WorkspaceIntent::SetPaneZoomDebounced {
                pane_id: "pane-1".into(),
                zoom: 1.5,
                delay_ms: Some(200),
            })
            .unwrap(),
        )
        .await
        .expect("SetPaneZoomDebounced");
        let flushed = ws
            .dispatch_json(serde_json::to_string(&WorkspaceIntent::FlushDebouncedCommits).unwrap())
            .await
            .expect("FlushDebouncedCommits");
        assert!(flushed.json.contains("\"pane-1\":1.5"));
        assert!(ws.close().await.clean);

        assert!(app.close().await.clean);
        assert_eq!(lib.close().await.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn standalone_media_stage_snapshot_emits_all_five_sink8_fields() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("lib-sink8-stage");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().to_string(), "ws-sink8".into())
                .await
                .expect("init local lib");
        let app =
            TroveUiApp::from_library(lib.clone(), "node-sink8".into(), None).expect("from_library");
        let stage = app
            .open_media_stage("pane-standalone-s8".into())
            .expect("open_media_stage");

        let target = MediaOpenTarget {
            session_id: "sess-standalone-s8".into(),
            query_generation: 1,
            row_id: "row-s8".into(),
            title: "Clip".into(),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: "file-s8".into(),
            expected_hash: "h".repeat(64),
            expected_size: 2048,
            alias_occurrence: None,
            media_kind: MediaItemKind::Video,
        };

        let restored_env = stage
            .dispatch_json(
                serde_json::to_string(&MediaStageIntent::RestoreTarget {
                    target,
                    position_ms: 42_000,
                })
                .unwrap(),
            )
            .await
            .expect("RestoreTarget");
        let restored_val: serde_json::Value = serde_json::from_str(&restored_env.json).unwrap();
        assert_eq!(restored_val["target_position_ms"], 42_000);
        assert_eq!(restored_val["restore_pending_position_ms"], 42_000);
        assert_eq!(restored_val["explicit_seek_epoch"], "0");
        assert_eq!(restored_val["first_frame_rendered"], false);
        assert_eq!(restored_val["audio_owner"], true);
        assert_eq!(restored_val["effective_muted"], false);
        let media_gen = trove_ui::u64_decimal_serde::parse_canonical_u64(
            restored_val["media_generation"].as_str().unwrap(),
        )
        .unwrap();

        let ff_env = stage
            .dispatch_json(
                serde_json::to_string(&MediaStageIntent::FirstFrameRendered {
                    media_generation: media_gen,
                })
                .unwrap(),
            )
            .await
            .expect("FirstFrameRendered");
        let ff_val: serde_json::Value = serde_json::from_str(&ff_env.json).unwrap();
        assert_eq!(ff_val["first_frame_rendered"], true);

        let muted_env = stage
            .dispatch_json(
                serde_json::to_string(&MediaStageIntent::SetAudioOwnership {
                    is_owner: false,
                    muted_by_coordinator: true,
                })
                .unwrap(),
            )
            .await
            .expect("SetAudioOwnership");
        let muted_val: serde_json::Value = serde_json::from_str(&muted_env.json).unwrap();
        assert_eq!(muted_val["audio_owner"], false);
        assert_eq!(muted_val["effective_muted"], true);

        let seek_env = stage
            .dispatch_json(serde_json::to_string(&MediaStageIntent::Seek { target_ms: 0 }).unwrap())
            .await
            .expect("Seek(0)");
        let seek_val: serde_json::Value = serde_json::from_str(&seek_env.json).unwrap();
        assert_eq!(seek_val["target_position_ms"], 0);
        assert!(seek_val["restore_pending_position_ms"].is_null());
        assert!(
            trove_ui::u64_decimal_serde::parse_canonical_u64(
                seek_val["explicit_seek_epoch"].as_str().unwrap()
            )
            .unwrap()
                >= 1
        );

        // Verify standalone snapshot JSON parses cleanly into canonical `MediaStageSnapshot`
        // once the host-directive envelope field `pending_work` is stripped.
        let mut canonical_obj = seek_val.as_object().unwrap().clone();
        canonical_obj.remove("pending_work");
        let parsed: MediaStageSnapshot =
            serde_json::from_value(serde_json::Value::Object(canonical_obj))
                .expect("standalone JSON must deserialize cleanly into MediaStageSnapshot");
        assert_eq!(parsed.target_position_ms, 0);
        assert!(parsed.explicit_seek_epoch >= 1);
        assert!(parsed.first_frame_rendered);
        assert!(!parsed.audio_owner);
        assert!(parsed.effective_muted);

        // Drive host close acks and verify clean teardown.
        let stage_for_ack = stage.clone();
        let ack_loop = tokio::spawn(async move {
            for _ in 0..80 {
                let Ok(env) = stage_for_ack.snapshot() else {
                    break;
                };
                let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
                let mut acked = false;
                if let Some(arr) = val["pending_work"].as_array() {
                    for item in arr {
                        let task = UiTaskRef {
                            instance_id: item["instance_id"].as_str().unwrap().into(),
                            session_id: item["session_id"].as_str().unwrap().into(),
                            generation: trove_ui::u64_decimal_serde::parse_canonical_u64(
                                item["generation"].as_str().unwrap(),
                            )
                            .unwrap(),
                            task_id: trove_ui::u64_decimal_serde::parse_canonical_u64(
                                item["task_id"].as_str().unwrap(),
                            )
                            .unwrap(),
                        };
                        let reply = match item["work"]["kind"].as_str() {
                            Some("stop_audio") => {
                                Some(MediaStageReply::AudioStopped { error: None })
                            }
                            Some("release_surfaces") => {
                                Some(MediaStageReply::SurfacesReleased { error: None })
                            }
                            Some("await_backend_close") => Some(MediaStageReply::BackendClosed {
                                acknowledged: true,
                                error: None,
                            }),
                            _ => None,
                        };
                        if let Some(r) = reply {
                            let _ = stage_for_ack
                                .complete_work_json(
                                    task.clone(),
                                    serde_json::to_string(&r).unwrap(),
                                )
                                .await;
                            let _ = stage_for_ack.acknowledge_work(task);
                            acked = true;
                        }
                    }
                }
                if val["close_phase"] == "closed" {
                    break;
                }
                if !acked {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        });
        assert!(stage.close().await.clean);
        ack_loop.await.unwrap();
        assert!(app.close().await.clean);
        assert_eq!(lib.close().await.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn coordinator_open_media_from_view_keeps_workspace_alive_and_routes_to_media_stage() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("lib-coord-open-media");
        let lib = TroveLibrary::initialize_local(
            root.to_string_lossy().to_string(),
            "ws-coord-media".into(),
        )
        .await
        .expect("init local lib");
        let app = TroveUiApp::from_library(lib.clone(), "node-coord-media".into(), None)
            .expect("from_library");
        let coord = app
            .open_coordinator(None, None)
            .await
            .expect("open_coordinator");
        let _ = coord
            .reconcile_panes_json()
            .await
            .expect("initial reconcile");

        let parse_ws_projection = |raw: &str| -> WorkspaceSnapshot {
            let mut val: serde_json::Value = serde_json::from_str(raw).unwrap();
            if let Some(obj) = val.as_object_mut() {
                obj.remove("pending_work");
            }
            serde_json::from_value(val).unwrap()
        };
        let ws_before =
            parse_ws_projection(&coord.workspace_snapshot_json().expect("ws snap"));
        let tab_id = ws_before.active_tab_id.clone();
        let mut view_pane_id = String::new();
        ws_before.tabs[&tab_id].root.for_each_pane(&mut |pane| {
            if pane.is_view() {
                view_pane_id = pane.pane_id.clone();
            }
        });
        assert!(!view_pane_id.is_empty());

        let target1 = MediaOpenTarget {
            session_id: "sess-coord-1".into(),
            query_generation: 1,
            row_id: "row-clip-1".into(),
            title: "First Clip".into(),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: "file-clip-1".into(),
            expected_hash: "a".repeat(64),
            expected_size: 4096,
            alias_occurrence: None,
            media_kind: MediaItemKind::Video,
        };

        // 1. First double-click spawns a split tab & emits WorkspaceWork::OpenMediaInPane.
        //    Workspace engine MUST stay alive (DirectiveCompleted, NOT Persisted!).
        let mut ws_stream = coord.workspace_states_json();
        let spawned_media_pane = coord
            .open_media_from_view_json(
                tab_id.clone(),
                view_pane_id.clone(),
                serde_json::to_string(&target1).unwrap(),
            )
            .await
            .expect("first open_media_from_view_json must succeed")
            .expect("must return spawned media pane id");

        // Wait deterministically (NO sleep!) for workspace ordered envelope stream to publish the split tab.
        let ws_after_first = loop {
            let env_json = ws_stream
                .next()
                .await
                .expect("workspace stream open")
                .expect("workspace envelope json");
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
            let snap = parse_ws_projection(&env.json);
            if snap.active_tab_id != tab_id {
                break snap;
            }
        };
        assert!(!ws_after_first.closed);
        let split_tab_id = ws_after_first.active_tab_id.clone();

        // Reconcile spawns the live MediaStageSession for `spawned_media_pane` AND delivers `target1` (P1-12)!
        let rec_json = coord
            .reconcile_panes_json()
            .await
            .expect("reconcile after split tab");
        let rec_val: serde_json::Value = serde_json::from_str(&rec_json).unwrap();
        assert!(
            rec_val["spawned_media_panes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v.as_str() == Some(spawned_media_pane.as_str())),
            "reconcile must spawn MediaStageSession for {spawned_media_pane}: {rec_val}"
        );
        let stage_after_first: serde_json::Value = serde_json::from_str(
            &coord
                .media_stage_snapshot_json(spawned_media_pane.clone())
                .expect("media_stage_snapshot_json after first open"),
        )
        .unwrap();
        assert_eq!(
            stage_after_first["current_target"]["file_id"].as_str(),
            Some("file-clip-1"),
            "P1-12: first media open MUST deliver target1 immediately after reconcile spawn!"
        );
        assert!(stage_after_first.get("pending_work").is_some());

        // 2. Second double-click from the split tab's view pane reuses the media pane
        //    AND routes the new target directly into `MediaStageSession`!
        let mut split_view_pane_id = String::new();
        ws_after_first.tabs[&split_tab_id]
            .root
            .for_each_pane(&mut |pane| {
                if pane.is_view() {
                    split_view_pane_id = pane.pane_id.clone();
                }
            });
        // Verify R1 zero-clone view_row_updates stream works directly on coordinator view panes.
        let mut view_rows = coord
            .view_row_updates(split_view_pane_id.clone())
            .expect("view_row_updates");
        let initial_row_frame = view_rows
            .next()
            .await
            .expect("initial row frame")
            .expect("row frame ok");
        assert_eq!(initial_row_frame.session_id, split_view_pane_id);
        drop(view_rows);

        let target2 = MediaOpenTarget {
            session_id: "sess-coord-1".into(),
            query_generation: 1,
            row_id: "row-clip-2".into(),
            title: "Second Clip".into(),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: "file-clip-2".into(),
            expected_hash: "b".repeat(64),
            expected_size: 8192,
            alias_occurrence: None,
            media_kind: MediaItemKind::Video,
        };
        let mut stage_stream = coord
            .media_stage_states_json(spawned_media_pane.clone())
            .expect("media_stage_states_json");
        let reused_pane = coord
            .open_media_from_view_json(
                split_tab_id,
                split_view_pane_id,
                serde_json::to_string(&target2).unwrap(),
            )
            .await
            .expect("second open_media_from_view_json must succeed")
            .expect("must return reused media pane id");
        assert_eq!(reused_pane, spawned_media_pane);

        // Wait deterministically on the media stage ordered envelope stream for `target2` (NO sleep!).
        let stage_val = loop {
            let env_json = stage_stream
                .next()
                .await
                .expect("media stage stream open")
                .expect("media stage envelope json");
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
            let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
            if val["current_target"]["file_id"].as_str() == Some("file-clip-2") {
                break val;
            }
        };
        assert_eq!(
            stage_val["current_target"]["file_id"].as_str(),
            Some("file-clip-2")
        );
        // Workspace engine STILL alive!
        let ws_after_second = parse_ws_projection(
            &coord
                .workspace_snapshot_json()
                .expect("workspace engine MUST stay alive after reuse"),
        );
        assert!(!ws_after_second.closed);
        drop(ws_stream);

        // P1-12: Coordinator media panes do NOT fabricate backend close acks! Drive real
        // host acknowledgements over `media_stage_states_json` + `complete_media_stage_work_json`!
        let coord_for_ack = coord.clone();
        let pane_for_ack = spawned_media_pane.clone();
        let ack_task = tokio::spawn(async move {
            let mut handled = BTreeSet::new();
            while let Some(Ok(env_json)) = stage_stream.next().await {
                let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
                let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
                if let Some(arr) = val["pending_work"].as_array() {
                    for item in arr {
                        let task_id = trove_ui::u64_decimal_serde::parse_canonical_u64(
                            item["task_id"].as_str().unwrap(),
                        )
                        .unwrap();
                        if !handled.insert(task_id) {
                            continue;
                        }
                        let task = UiTaskRef {
                            instance_id: item["instance_id"].as_str().unwrap().into(),
                            session_id: item["session_id"].as_str().unwrap().into(),
                            generation: trove_ui::u64_decimal_serde::parse_canonical_u64(
                                item["generation"].as_str().unwrap(),
                            )
                            .unwrap(),
                            task_id,
                        };
                        let reply = match item["work"]["kind"].as_str() {
                            Some("stop_audio") => {
                                Some(MediaStageReply::AudioStopped { error: None })
                            }
                            Some("release_surfaces") => {
                                Some(MediaStageReply::SurfacesReleased { error: None })
                            }
                            Some("await_backend_close") => Some(MediaStageReply::BackendClosed {
                                acknowledged: true,
                                error: None,
                            }),
                            _ => None,
                        };
                        if let Some(r) = reply {
                            let _ = coord_for_ack
                                .complete_media_stage_work_json(
                                    pane_for_ack.clone(),
                                    task,
                                    serde_json::to_string(&r).unwrap(),
                                )
                                .await;
                        }
                    }
                }
                if val["close_phase"] == "closed"
                    || val["close_phase"].get("phase").and_then(|v| v.as_str()) == Some("closed")
                {
                    break;
                }
            }
        });

        let coord_close = coord.close().await;
        ack_task.await.unwrap();
        assert!(coord_close.clean, "coord close: {coord_close:?}");
        assert!(app.close().await.clean);
        assert_eq!(lib.close().await.first_error, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wave3_review_p0_p1_ffi_security_persistence_drain_and_coordinator_contracts() {
        use std::sync::Mutex as StdMutex;
        use std::sync::atomic::AtomicBool as StdAtomicBool;

        // 1. Failing / controllable foreign UiStoragePort for P0-8 & P0-9 tests.
        struct ControllablePort {
            slots: StdMutex<BTreeMap<(String, String), String>>,
            fail_load: StdAtomicBool,
            fail_cas: StdAtomicBool,
        }
        impl UiStoragePort for ControllablePort {
            fn load(&self, namespace: String, key: String) -> Result<Option<String>, UiFfiError> {
                if self.fail_load.load(Ordering::Acquire) {
                    return Err(UiFfiError::Internal {
                        message: "simulated storage load failure".into(),
                    });
                }
                Ok(self.slots.lock().unwrap().get(&(namespace, key)).cloned())
            }
            fn save(
                &self,
                namespace: String,
                key: String,
                payload: Option<String>,
            ) -> Result<(), UiFfiError> {
                if self.fail_cas.load(Ordering::Acquire) {
                    return Err(UiFfiError::Internal {
                        message: "simulated storage save failure".into(),
                    });
                }
                let mut guard = self.slots.lock().unwrap();
                match payload.filter(|s| !s.is_empty()) {
                    Some(v) => {
                        guard.insert((namespace, key), v);
                    }
                    None => {
                        guard.remove(&(namespace, key));
                    }
                }
                Ok(())
            }
            fn compare_and_swap(
                &self,
                namespace: String,
                key: String,
                expected: Option<String>,
                next: Option<String>,
            ) -> Result<bool, UiFfiError> {
                if self.fail_cas.load(Ordering::Acquire) {
                    return Err(UiFfiError::Internal {
                        message: "simulated storage CAS failure".into(),
                    });
                }
                let mut guard = self.slots.lock().unwrap();
                let cur = guard.get(&(namespace.clone(), key.clone())).cloned();
                let exp = expected.filter(|s| !s.is_empty());
                if cur != exp {
                    return Ok(false);
                }
                match next.filter(|s| !s.is_empty()) {
                    Some(v) => {
                        guard.insert((namespace, key), v);
                    }
                    None => {
                        guard.remove(&(namespace, key));
                    }
                }
                Ok(true)
            }
        }

        // 2. Secret-leaking foreign transport callback for P0-4 sanitization tests.
        struct LeakyTransport;
        impl UiManagementTransportCallback for LeakyTransport {
            fn transport_kind(&self) -> String {
                "web_worker_bridge".into()
            }
            fn execute_json(
                &self,
                _request_json: String,
                _cancellation: Arc<crate::MediaReadCancellation>,
            ) -> BoxFuture<'_, Result<String, UiFfiError>> {
                Box::pin(async move {
                    Err(UiFfiError::PermissionDenied {
                        message:
                            "Bearer TOP_SECRET_TOKEN_999 failed at https://secret.example/auth=xyz"
                                .into(),
                    })
                })
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("lib-review-p0");
        let lib =
            TroveLibrary::initialize_local(root.to_string_lossy().into_owned(), "ws-review".into())
                .await
                .expect("init local lib");
        let app = TroveUiApp::from_library(lib.clone(), "node-review".into(), None)
            .expect("from_library");
        app.set_management_authorization(true, false, Some("node-review".into()))
            .await
            .expect("auth node-review");

        // P0-9: Failing storage port load MUST fail closed in `open_coordinator`!
        let port = Arc::new(ControllablePort {
            slots: StdMutex::new(BTreeMap::new()),
            fail_load: StdAtomicBool::new(true),
            fail_cas: StdAtomicBool::new(false),
        });
        app.attach_storage_port(port.clone())
            .expect("attach_storage_port");
        assert!(
            app.open_coordinator(None, None).await.is_err(),
            "P0-9: open_coordinator MUST fail closed when command journal load fails!"
        );

        // P0-8 & P0-9: Record an ordinary entry in the attached journal -> hydrates into coordinator!
        port.fail_load.store(false, Ordering::Release);
        let journal = app
            .open_command_journal(None)
            .expect("open_command_journal");
        let seeded = OrdinaryJournalEntry {
            command_id: "cmd-hydrate-1".into(),
            workspace_id: "ws-review".into(),
            category: ActionCategory::WorkWrite,
            action_key: "work.rate".into(),
            target_entity_id: "work-h1".into(),
            frozen: trove_ui::FrozenActionTarget {
                target_entity_id: "work-h1".into(),
                binding_id: None,
                expected_version: None,
                params: serde_json::json!({ "rating100": 80 }),
                previous_rating100: None,
                active_filter_may_exclude: false,
            },
            idempotent_reconcilable: true,
            created_at_ms: 100,
            status: JournalCommandStatus::Pending,
        };
        journal
            .record_ordinary_pending_json(serde_json::to_string(&seeded).unwrap())
            .await
            .expect("record ordinary pending");

        let ws_store_path = dir.path().join("coord-ws.json");
        let coord = app
            .open_coordinator(None, Some(ws_store_path.to_string_lossy().into_owned()))
            .await
            .expect("open_coordinator with attached journal");
        let ac_snap: serde_json::Value =
            serde_json::from_str(&coord.action_center_snapshot_json().unwrap()).unwrap();
        assert!(
            ac_snap["commands"].get("cmd-hydrate-1").is_some(),
            "P0-8/P0-9: ordinary command in attached journal MUST hydrate into coordinator ActionCenter: {ac_snap}"
        );
        let _ = coord.reconcile_panes_json().await.expect("reconcile");
        let coord_snap: serde_json::Value =
            serde_json::from_str(&coord.snapshot_json().unwrap()).unwrap();
        let active_view_pane = coord_snap["active_view_pane_ids"][0]
            .as_str()
            .unwrap()
            .to_owned();

        // P0-9: Failing CAS checkpoint BEFORE mutation MUST fail closed and block execution!
        port.fail_cas.store(true, Ordering::Release);
        let mut ac_stream = coord.action_center_states_json();
        let _ = coord
            .dispatch_action_json(
                serde_json::to_string(&ActionIntent::RateWork {
                    command_id: "cmd-checkpoint-fail".into(),
                    work_id: "work-no-exec".into(),
                    binding_id: None,
                    expected_version: None,
                    previous_rating100: None,
                    input: trove_ui::WorkRatingInput::Stars { stars: 4 },
                    active_filter_may_exclude: false,
                })
                .unwrap(),
            )
            .await
            .expect("dispatch accepted into reducer");
        let failed_snap = loop {
            let env_json = ac_stream.next().await.unwrap().unwrap();
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
            let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
            if val["commands"]["cmd-checkpoint-fail"]["status"]["status"].as_str() == Some("failed")
            {
                break val;
            }
        };
        assert!(
            failed_snap["commands"]["cmd-checkpoint-fail"]["status"]["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("simulated storage CAS failure"),
            "P0-9: pre-dispatch checkpoint failure must fail closed with storage error: {failed_snap}"
        );
        port.fail_cas.store(false, Ordering::Release);
        drop(ac_stream);

        // P0-3: Read-only ceiling & write restrictions propagate to coordinator & block ALL write intents!
        app.set_read_only_ceiling(true)
            .await
            .expect("set_read_only_ceiling(true)");
        assert!(matches!(
            coord
                .dispatch_action_json(
                    serde_json::to_string(&ActionIntent::RateWork {
                        command_id: "cmd-ro-blocked".into(),
                        work_id: "work-ro".into(),
                        binding_id: None,
                        expected_version: None,
                        previous_rating100: None,
                        input: trove_ui::WorkRatingInput::Stars { stars: 5 },
                        active_filter_may_exclude: false,
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        assert!(matches!(
            coord
                .dispatch_view_json(
                    active_view_pane.clone(),
                    serde_json::to_string(&ViewIntent::ReRandomizeRule {
                        command_id: "cmd-rerand-ro".into(),
                        rule_key: None,
                        scope: None,
                        order_index: Some(0),
                        new_seed: None,
                        expected_version: None,
                    })
                    .unwrap(),
                )
                .await,
            Err(UiFfiError::PermissionDenied { .. })
        ));
        let conn_decision: UiDispatchDecision = serde_json::from_str(
            &coord
                .dispatch_connection_json(
                    serde_json::to_string(&ConnectionIntent::UpdateCapabilities {
                        capabilities: Capabilities {
                            local_library: true,
                            local_management: true,
                            remote_media: true,
                            remote_management: true,
                            search_ready: true,
                        },
                    })
                    .unwrap(),
                )
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(conn_decision.admission, "applied");
        let conn_after_widen: serde_json::Value =
            serde_json::from_str(&coord.connection_snapshot_json().unwrap()).unwrap();
        assert_eq!(
            conn_after_widen["capabilities"]["local_management"], false,
            "P0-3: coordinator connection UpdateCapabilities must clamp against app ceiling!"
        );
        assert_eq!(
            conn_after_widen["capabilities"]["remote_management"], false,
            "P0-3: coordinator connection UpdateCapabilities must clamp remote_management!"
        );

        // P0-2: Portable management enforces authoritative ceilings & live revocation!
        let pm_ro = app
            .open_portable_management(Some("node-review".into()))
            .expect("open_portable_management under read-only");
        pm_ro
            .update_capabilities_json(
                serde_json::to_string(&Capabilities {
                    local_library: true,
                    local_management: true,
                    remote_media: true,
                    remote_management: true,
                    search_ready: true,
                })
                .unwrap(),
            )
            .expect("update_capabilities_json");
        let pm_ro_snap: serde_json::Value =
            serde_json::from_str(&pm_ro.snapshot_json().unwrap()).unwrap();
        assert_eq!(
            pm_ro_snap["capabilities"]["local_management"], false,
            "P0-2: update_capabilities_json MUST NOT bypass read-only ceiling!"
        );
        assert!(pm_ro.close().await.clean);

        app.set_read_only_ceiling(false)
            .await
            .expect("lift read_only_ceiling");

        // P0-4: Foreign transport callback secret error is sanitized to static diagnostic!
        let pm_leaky = app
            .open_portable_management_with_transport(
                Some("node-review".into()),
                Arc::new(LeakyTransport),
            )
            .expect("open_portable_management_with_transport");
        let mut pm_stream = pm_leaky.states_json();
        let _ = pm_leaky
            .dispatch_subscriptions_json(
                serde_json::to_string(&SubscriptionOpsIntent::LoadProviderGroups).unwrap(),
            )
            .await
            .expect("dispatch LoadProviderGroups");
        let sanitized_snap = loop {
            let json = pm_stream.next().await.unwrap().unwrap();
            let val: serde_json::Value = serde_json::from_str(&json).unwrap();
            if val["subscriptions"]["last_error"].is_object() {
                break json;
            }
        };
        assert!(
            !sanitized_snap.contains("TOP_SECRET_TOKEN_999")
                && !sanitized_snap.contains("secret.example"),
            "P0-4: foreign transport callback error leaked into snapshot: {sanitized_snap}"
        );
        drop(pm_stream);
        assert!(pm_leaky.close().await.clean);

        // P0-1: Dropping TroveUiPortableManagement with claimed work retains drain & ack endpoint
        // in ChildRegistry so host can acknowledge via TroveUiApp even AFTER dropping handle!
        let pm_drop_ack = app
            .open_portable_management(Some("node-review".into()))
            .expect("open_portable_management drop-ack");
        let _ = pm_drop_ack
            .dispatch_routes_json(
                serde_json::to_string(&RouteOpsIntent::EnableRouteNode {
                    node_id: "edge-1".into(),
                    enabled: true,
                })
                .unwrap(),
            )
            .await
            .expect("EnableRouteNode");
        let claimed: Vec<serde_json::Value> =
            serde_json::from_str(&pm_drop_ack.claim_ready_json("routes".into()).unwrap()).unwrap();
        assert_eq!(claimed.len(), 1);
        let claimed_tid = trove_ui::u64_decimal_serde::parse_canonical_u64(
            claimed[0]["task_id"].as_str().unwrap(),
        )
        .unwrap();
        let claimed_tid_str = claimed_tid.to_string();
        drop(pm_drop_ack);
        let unsettled: Vec<serde_json::Value> =
            serde_json::from_str(&app.unsettled_management_tasks_json().unwrap()).unwrap();
        assert!(
            unsettled.iter().any(|item| {
                item["domain"].as_str() == Some("routes")
                    && item["task_id"].as_str() == Some(claimed_tid_str.as_str())
            }),
            "P0-1: ChildRegistry must retain unsettled claimed portable task after drop: {unsettled:?}"
        );
        assert!(
            app.acknowledge_retained_management_cancellation("routes".into(), claimed_tid)
                .unwrap(),
            "P0-1: TroveUiApp retained endpoint must acknowledge dropped portable management task!"
        );
        let unsettled_after: Vec<serde_json::Value> =
            serde_json::from_str(&app.unsettled_management_tasks_json().unwrap()).unwrap();
        assert!(
            !unsettled_after
                .iter()
                .any(|item| item["task_id"].as_str() == Some(claimed_tid_str.as_str())),
            "task must clear after retained acknowledgement: {unsettled_after:?}"
        );

        // P0-10: Workspace disk persist error during coordinator close MUST make close report non-clean!
        std::fs::create_dir_all(&ws_store_path)
            .expect("create directory at workspace_store_path to trigger disk persist error");
        let coord_close = coord.close().await;
        assert!(
            !coord_close.clean
                && coord_close
                    .errors
                    .iter()
                    .any(|e| e.contains("workspace write failed")),
            "P0-10: coordinator workspace persist error MUST produce clean=false with real error: {coord_close:?}"
        );
        drop(coord);

        // Clean app close now that the intentionally failing coordinator was dropped and
        // the dropped portable management task was acknowledged via ChildRegistry!
        let app_close = app.close().await;
        assert!(app_close.clean, "app close must be clean: {app_close:?}");
        assert_eq!(lib.close().await.first_error, None);
    }
}
