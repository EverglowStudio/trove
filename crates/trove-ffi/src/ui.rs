//! UniFFI-exported `trove-ui` session handles and live driver bindings.
//!
//! Exposes `trove-ui`'s real `rust-state` state machines and live `trove_core::library::Library` /
//! `trove_management` drivers across Swift (Mac Catalyst / iOS) and WASM hosts while keeping
//! business state, optimistic concurrency, cancellation, persistence, and close drains in Rust.

// Generated Node/Wasm hosts refer to the defining modules of exported records.
pub mod action_driver;
pub mod adjacent;
pub mod app;
pub mod app_state;
pub mod coordinator;
pub mod diagnostics;
pub mod envelope;
pub mod journal_store;
pub mod portable_management;
pub mod publisher;
#[cfg(test)]
use action_driver::classify_reconcile_precheck_error;
use action_driver::{
    enforce_action_intent_permissions, execute_action_work_with_journal_checkpoint,
};
pub use app::TroveUiApp;
pub(crate) use app_state::AppCoordinator;
#[cfg(unix)]
use app_state::LiveManagementRecord;
use app_state::{ManagementScope, RetainedDrain};
pub use coordinator::TroveUiCoordinatorHandle;
pub use diagnostics::{UiDiagnostics, UiMetric};
pub use envelope::{UiDispatchDecision, UiHostTaskIdentity, UiSnapshotEnvelope};
use journal_store::AppJournalCommandStore;
pub use journal_store::{TroveUiCommandJournal, WorkspaceJournalStore};
pub use portable_management::{TroveUiPortableManagement, UiManagementTransportCallback};
// Generated Wasm hosts refer to the defining modules of exported records.
pub mod receipts;
pub mod registry;
pub mod rows;
pub use rows::{UiRowBatch, UiRowFrame, UiRowRun};
pub mod schema;
mod session;
#[cfg(feature = "ui-smoke")]
mod smoke_fixture;
#[cfg(feature = "ui-smoke")]
mod smoke_recording;
pub mod storage;
pub use storage::{SqliteJournalStoragePort, UiStoragePort};
pub mod view_editor;
pub use view_editor::TroveUiViewEditor;
mod workspace_store;
pub use adjacent::{AdjacentImageInput, ImageInputReceipt};

#[cfg(test)]
use rust_runtime::BoxFuture;
use rust_runtime::TaskHandle;
#[cfg(test)]
use rust_state::Store;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
#[cfg(test)]
use std::{collections::BTreeSet, sync::atomic::Ordering};
use tokio::sync::watch;
#[cfg(test)]
use trove_ui::{
    ActionCategory, ActionCenter, ActionIntent, ActivityReply, ConnectionIntent, MediaStageIntent,
    MediaStageReply, MediaStageSession, RouteCatalogSnapshot, RouteChoiceValue, RouteOpsIntent,
    RouteOpsReply, SubscriptionOpsIntent, SubscriptionOpsReply, ThumbnailIntent, ThumbnailReply,
    ViewIntent,
};
use trove_ui::{
    BoundaryNotice, MediaItemKind, MediaOpenTarget, MediaPaneBinding, MediaStageClosePhase,
    MediaStageError, MediaStageErrorKind, MediaStageSnapshot, MediaStageWork, OutputLease,
    PlaybackIntent, PlaybackState, ResourceBudget, ThumbnailKey, ThumbnailWindowSnapshot,
    ThumbnailWork, UiError, UiErrorCode, VIEW_PAGE_SIZE, ViewSnapshot, WorkspaceSnapshot,
    build_batch_view_context, build_batch_works_view_spec,
    driver::{
        fulfill_media_stage_boundary_request, prepare_view_row_action_intent,
        query_remote_watermark_confirmation, resolve_media_sequence_for_source,
    },
    query_depends_on_rating,
};
use weft_core::ConnectError;

use crate::{
    MediaError,
    library::{LibraryError, LibraryMediaOpenTarget, TroveLibrary, TroveLibraryMedia},
};
use receipts::{Directives, PendingWorkDirective};
pub use receipts::{UiTaskRef, UiWorkDisposition, UiWorkResult, UiWorkState};
use session::{ClosableSession, Delivery, UiSession};

type ActiveStageMedia = Arc<Mutex<Option<(u64, Arc<TroveLibraryMedia>)>>>;

/// Bounded wait for platform-owned media-stage close acknowledgements before surfacing timeout.
const MEDIA_STAGE_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// Bounded wait for in-flight Rust media reads to drain before proceeding with media close.
const MEDIA_READ_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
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

#[derive(Deserialize, Clone, Debug, PartialEq, Eq)]
struct SyncedStageSignature {
    tab_id: String,
    #[serde(with = "trove_ui::u64_decimal_serde")]
    media_generation: u64,
    binding: MediaPaneBinding,
    is_playing: bool,
    position_ms: u64,
    restore_pending: bool,
    position_is_explicit: bool,
}

/// JSON view of `MediaStageSnapshot` embedding unacknowledged host-owned work directives.
#[derive(Serialize)]
struct JsonMediaStageSnapshot<'a> {
    pane_id: &'a str,
    open_id: &'a str,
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
        open_id: &view.open_id,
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

/// Trusted portable wall-clock sample in Unix milliseconds (works on both native and wasm32).
fn portable_unix_ms() -> Option<u64> {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::library::TroveLibrary;
    use futures::StreamExt;
    use rust_state::Store;
    use trove_core::library::views::presets::{AppBuiltinMountRefs, app_builtin_views_with_refs};
    use trove_ui::{
        ActionReply, ActionWork, Capabilities, CommandPersistenceStore, JournalCommandStatus,
        OrdinaryJournalEntry, ReconcileOutcome,
        driver::{CANONICAL_BUILTIN_SIMILAR_SEED, execute_action_work_with_store},
    };
    use weft_core::ErrorCode;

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
        let claimed_task: UiTaskRef =
            serde_json::from_value(claimed_arr[0]["task"].clone()).unwrap();
        assert_eq!(claimed_task.instance_id, pm_claim.management_instance_id());
        assert_eq!(claimed_task.session_id, "routes");
        pm_claim
            .complete_work_json(
                claimed_task,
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

        // 4. R3 Thumbnails tiered complete_thumbnail_work_json + batch ack & R4 Workspace debounce
        //    directly on a single-root TroveUiCoordinatorHandle (zero legacy standalone handles).
        let coord2 = app
            .open_coordinator(None, None)
            .await
            .expect("reopen coordinator after prior close");
        let mut thumb_updates = coord2.thumbnails_pending_updates_json();
        coord2
            .dispatch_thumbnails_json(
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
            serde_json::from_str(&coord2.thumbnails_pending_work_json().unwrap()).unwrap();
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
        let _ = coord2
            .complete_thumbnail_work_json(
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
            .expect("complete_thumbnail_work DecodeThumbnail");
        assert!(
            coord2
                .reconcile_thumbnails_work()
                .await
                .unwrap()
                .unacknowledged
                .is_empty(),
            "non-lease DecodeThumbnail must auto-acknowledge in one round-trip"
        );
        // Clear viewport to trigger `ReleaseLease` (`requires_two_phase_ack: true`), proving R3
        // tiered completion preserves two-phase receipt until `acknowledge_thumbnail_batch`.
        coord2
            .dispatch_thumbnails_json(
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
            serde_json::from_str(&coord2.thumbnails_pending_work_json().unwrap()).unwrap();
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
        let _ = coord2
            .complete_thumbnail_work_json(
                rel_task.clone(),
                serde_json::to_string(&ThumbnailReply::LeaseReleased {
                    lease_id: "lease-1".into(),
                })
                .unwrap(),
            )
            .await
            .expect("complete ReleaseLease");
        assert_eq!(
            coord2
                .reconcile_thumbnails_work()
                .await
                .unwrap()
                .unacknowledged,
            vec![rel_task.clone()],
            "two-phase lease task MUST remain unacknowledged until explicit acknowledge_thumbnail_batch"
        );
        assert_eq!(
            coord2
                .acknowledge_thumbnail_batch(vec![rel_task])
                .expect("acknowledge_thumbnail_batch"),
            1
        );
        drop(thumb_updates);

        coord2
            .dispatch_workspace_json(
                serde_json::to_string(&WorkspaceIntent::SetPaneZoomDebounced {
                    pane_id: "pane-1".into(),
                    zoom: 1.5,
                    delay_ms: Some(200),
                })
                .unwrap(),
            )
            .await
            .expect("SetPaneZoomDebounced");
        let _ = coord2
            .dispatch_workspace_json(
                serde_json::to_string(&WorkspaceIntent::FlushDebouncedCommits).unwrap(),
            )
            .await
            .expect("FlushDebouncedCommits");
        let ws_snap = coord2
            .workspace_snapshot_json()
            .expect("workspace snapshot");
        assert!(ws_snap.contains("\"pane-1\":1.5"));
        let coord2_close = coord2.close().await;
        assert!(
            coord2_close.clean,
            "reopened coordinator close failed: {coord2_close:?}"
        );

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
        let ws_before = parse_ws_projection(&coord.workspace_snapshot_json().expect("ws snap"));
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
            let env_json = pm_stream.next().await.unwrap().unwrap();
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
            let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
            if val["subscriptions"]["last_error"].is_object() {
                break env_json;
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
        let claimed_task: UiTaskRef = serde_json::from_value(claimed[0]["task"].clone()).unwrap();
        assert_eq!(
            claimed_task.instance_id,
            pm_drop_ack.management_instance_id()
        );
        assert_eq!(claimed_task.session_id, "routes");
        drop(pm_drop_ack);
        let unsettled: Vec<UiTaskRef> =
            serde_json::from_str(&app.unsettled_management_tasks_json().unwrap()).unwrap();
        assert!(
            unsettled.contains(&claimed_task),
            "P0-1/P1-10: ChildRegistry must retain unsettled claimed 4-tuple task after drop: {unsettled:?}"
        );
        assert!(
            app.acknowledge_retained_management_cancellation(claimed_task.clone())
                .unwrap(),
            "P0-1/P1-10: TroveUiApp retained endpoint must acknowledge dropped portable management task!"
        );
        let unsettled_after: Vec<UiTaskRef> =
            serde_json::from_str(&app.unsettled_management_tasks_json().unwrap()).unwrap();
        assert!(
            !unsettled_after.contains(&claimed_task),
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
