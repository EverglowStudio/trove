//! Portable Rust UI state modules for Trove (Catalyst, Extension, Web, Electron).
//!
//! Owns business view sessions, workspace pane trees & layout solver, inspector,
//! action center & Work rating/undo, view editor & persistent random seeds,
//! thumbnail window budgets, media stage navigation & close drain, and management
//! operations (`SubscriptionOps`, `RouteOps`, `ActivitySession`) without depending
//! on Swift, React, or a specific daemon process.

#![forbid(unsafe_code)]

pub mod action_center;
pub mod command_journal;
pub mod connection;
pub mod coordinator;
#[cfg(feature = "flight-recording")]
mod coordinator_recording;
pub mod driver;
pub mod error;
pub mod inspector;
pub mod management_ops;
pub mod media_stage;
#[cfg(feature = "ui-smoke")]
pub mod smoke;
#[cfg(feature = "ui-smoke")]
pub mod smoke_fixture;
#[cfg(all(feature = "ui-smoke", not(target_arch = "wasm32")))]
pub mod smoke_replay;
pub mod thumbnails;
pub mod view_editor;
pub mod view_session;
pub mod workspace;

/// Lossless JSON serialization for `ItemVersion` (`Vec<ItemPeerVersion>`).
///
/// Encodes `peer_id: u64` as a decimal JSON string so JavaScript `JSON.parse`
/// (53-bit IEEE-754 mantissa) never loses precision and Swift `Codable` never
/// overflows signed `Int64`, while deserializing either a decimal string or a
/// `u64` integer for backward compatibility with existing Rust callers.
pub mod item_version_serde {
    use serde::{
        Deserialize, Deserializer, Serialize, Serializer,
        de::{self, Visitor},
    };
    use std::fmt;
    use weft_core::items::{ItemPeerVersion, ItemVersion};

    fn serialize_u64_as_string<S: Serializer>(
        value: &u64,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }

    fn deserialize_u64_from_string_or_int<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<u64, D::Error> {
        struct PeerIdVisitor;

        impl Visitor<'_> for PeerIdVisitor {
            type Value = u64;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a u64 peer_id encoded as a decimal string or unsigned integer")
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                Ok(value)
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                u64::try_from(value).map_err(|_| E::custom("peer_id must be non-negative"))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                value
                    .parse::<u64>()
                    .map_err(|_| E::custom("invalid decimal u64 peer_id"))
            }
        }

        deserializer.deserialize_any(PeerIdVisitor)
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct WirePeerVersion {
        #[serde(
            serialize_with = "serialize_u64_as_string",
            deserialize_with = "deserialize_u64_from_string_or_int"
        )]
        peer_id: u64,
        counter: u32,
    }

    pub fn serialize<S: Serializer>(
        version: &ItemVersion,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let wire: Vec<WirePeerVersion> = version
            .iter()
            .map(|entry| WirePeerVersion {
                peer_id: entry.peer_id,
                counter: entry.counter,
            })
            .collect();
        wire.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ItemVersion, D::Error> {
        let wire = Vec::<WirePeerVersion>::deserialize(deserializer)?;
        Ok(wire
            .into_iter()
            .map(|entry| ItemPeerVersion {
                peer_id: entry.peer_id,
                counter: entry.counter,
            })
            .collect())
    }

    pub mod option {
        use super::*;

        pub fn serialize<S: Serializer>(
            version: &Option<ItemVersion>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            match version {
                Some(entries) => {
                    let wire: Vec<WirePeerVersion> = entries
                        .iter()
                        .map(|entry| WirePeerVersion {
                            peer_id: entry.peer_id,
                            counter: entry.counter,
                        })
                        .collect();
                    serializer.serialize_some(&wire)
                }
                None => serializer.serialize_none(),
            }
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<ItemVersion>, D::Error> {
            let wire = Option::<Vec<WirePeerVersion>>::deserialize(deserializer)?;
            Ok(wire.map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| ItemPeerVersion {
                        peer_id: entry.peer_id,
                        counter: entry.counter,
                    })
                    .collect()
            }))
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub use action_center::JsonFileCommandStore;
pub use action_center::{
    ActionCategory, ActionCenter, ActionCenterSnapshot, ActionFact, ActionIntent, ActionMetric,
    ActionRecord, ActionReply, ActionWork, CommandPersistenceStore, CommandReceipt, CommandStatus,
    FrozenActionTarget, InMemoryCommandStore, PersistedPendingCommand, ReconcileOutcome, UndoToken,
    WorkRatingInput, canonical_category_for_action_key, is_work_rated, matches_min_stars,
    parse_rating_patch_from_params,
};
#[cfg(not(target_arch = "wasm32"))]
pub use command_journal::JsonDirJournalStoragePort;
pub use command_journal::{
    CommandJournalStoragePort, DualClassCommandJournal, InMemoryJournalStoragePort,
    JOURNAL_NS_COLUMN_PREFS, JOURNAL_NS_ORDINARY, JOURNAL_NS_SAVE_AS, JournalCommandStatus,
    OrdinaryJournalEntry, SaveAsCheckpointTicket, SaveAsJournalEnvelope, WorkspaceJournalStore,
};
pub use connection::{
    Capabilities, ConnectionFact, ConnectionIntent, ConnectionMetric, ConnectionPhase,
    ConnectionReply, ConnectionSession, ConnectionSnapshot, ConnectionWork, SyncCommitRecord,
    SyncCommitState, TrackedCommand,
};
pub use coordinator::{
    CoordinatorSnapshot, DesiredPaneTopology, PaneReconcileSummary, TroveUiCoordinator,
    WorkRatingContext, action_center_to_inspector_routes, action_center_to_view_routes,
    build_pane_thumbnail_requests, connection_to_action_center_routes, connection_to_view_routes,
    desired_pane_topology, frozen_write_to_action_intent, inspector_to_action_center_routes,
    view_to_media_stage_routes, view_to_workspace_routes,
};
#[cfg(feature = "flight-recording")]
pub use coordinator_recording::{
    DEFAULT_MAX_RETIRED_BYTES, DEFAULT_MAX_RETIRED_EVENTS, MAX_CAUSAL_EDGES,
    MAX_CONCURRENT_EXPORTS, MAX_RETIRED_SESSIONS, a1_to_synthetic_action_script,
};
pub use error::{
    MediaItemKind, PaneId, SplitId, TabId, UiDebounceDeadline, UiError, UiErrorCode, ViewSessionId,
};
pub use inspector::{
    DisambiguationState, FrozenWriteTarget, InspectorDetail, InspectorFact, InspectorIntent,
    InspectorMemberSummary, InspectorMetric, InspectorPhase, InspectorRelation, InspectorReply,
    InspectorSession, InspectorSnapshot, InspectorTarget, InspectorWork, WorkBindingCandidate,
};
pub use management_ops::{
    ActivityFact, ActivityIntent, ActivityMetric, ActivityReply, ActivitySession, ActivitySnapshot,
    ActivityWork, BatchResultEntry, BatchResultOutcome, BatchResultsSummary, BatchViewStatus,
    CANONICAL_OBSERVATION_NAMESPACE, EffectiveRouteDisplay, EffectiveRouteSource,
    JobObservationKey, JobProgressView, JobRowState, JobTargetRowState,
    MAX_WATCH_RECONNECT_ATTEMPTS, ManagementTransportExecutor, ManagementTransportKind,
    ManagementTransportRequest, ManagementTransportResponse, OBSERVATION_STALE_AFTER_MS,
    ObservationLifecycleStatus, ObservationWatermark, ObservedJobState, PaidSyncApplyReceiptState,
    PaidSyncItemStatus, PaidSyncPreviewItemState, PaidSyncPreviewState, PaidSyncReconcileItemState,
    PaidSyncReconcileOutcome, PortableClockFn, PortableManagementCore, PortableManagementSnapshot,
    ProviderAccountOption, ProviderGroupState, ResultsCoverage, RouteCatalogSnapshot,
    RouteChoiceValue, RouteNodeDisplay, RouteOps, RouteOpsFact, RouteOpsIntent, RouteOpsMetric,
    RouteOpsReply, RouteOpsSnapshot, RouteOpsWork, RoutePoolDisplay, RouteSubscriptionDisplay,
    RunNowState, SettledRunSummary, StageMeterView, SubscriptionLiveProgress, SubscriptionOps,
    SubscriptionOpsFact, SubscriptionOpsIntent, SubscriptionOpsMetric, SubscriptionOpsReply,
    SubscriptionOpsSnapshot, SubscriptionOpsWork, SubscriptionRowState, TotalKind,
    ViewThisBatchState, WaitingReason, classify_activity_work, classify_route_work,
    classify_subscription_work, default_portable_unix_ms, mask_route_subscription_label,
    resolve_effective_route, sanitize_activity_reply, sanitize_management_error,
    sanitize_management_error_id, sanitize_route_reply, sanitize_subscription_reply,
    static_management_error_message, validate_subscription_draft,
};
pub use media_stage::{
    BoundaryNotice, EXPLICIT_SEEK_TOLERANCE_MS, MediaNavigationStep, MediaOpenTarget,
    MediaSequence, MediaSequenceSource, MediaSequenceWindow, MediaStageClosePhase,
    MediaStageCloseReport, MediaStageError, MediaStageErrorKind, MediaStageFact, MediaStageIntent,
    MediaStageMetric, MediaStageReply, MediaStageSession, MediaStageSnapshot, MediaStageWork,
    PlaybackIntent, PlaybackState, RESTORE_POSITION_TOLERANCE_MS, SequenceContinuationDirection,
    SimilarClusterMediaGroup, SimilarMediaEntry, WorkMediaGroup, reached_explicit_seek_target,
    reached_restored_position,
};
pub use thumbnails::{
    CacheEntry, DEFAULT_CACHE_LOW_WATERMARK_BYTES, DEFAULT_MAX_ACTIVE_PLAYERS,
    DEFAULT_MAX_CACHE_BYTES, DEFAULT_MAX_CONCURRENT_DECODES, DEFAULT_MAX_DECODED_PIXEL_BYTES,
    DEFAULT_VISIBLE_OUTPUT_LEASES, MAX_RETRYABLE_DECODE_ATTEMPTS, OutputLease,
    PaneThumbnailViewport, ResourceBudget, ThumbnailDerivationKind, ThumbnailFact, ThumbnailIntent,
    ThumbnailKey, ThumbnailMetric, ThumbnailPixelTier, ThumbnailPriority, ThumbnailReply,
    ThumbnailRequest, ThumbnailWindowSession, ThumbnailWindowSnapshot, ThumbnailWork,
};
pub use view_editor::{
    ConflictResolution, EditorCapabilities, EditorPermissions, OrderTargetDescription,
    PendingSaveAsCommand, PendingSaveAsKey, PendingSaveAsLedger, SourceChangeImpact,
    ViewEditorFact, ViewEditorIntent, ViewEditorMetric, ViewEditorPhase, ViewEditorReply,
    ViewEditorSession, ViewEditorSnapshot, ViewEditorWork, ViewPreviewResult,
    canonical_item_version_digest, describe_order_targets, is_uncertain_save_as_error,
};
pub use view_session::{
    AvailableAction, Badge, BadgeTone, BatchViewOpenContext, BuiltinViewAlias,
    ColumnAnchorRestoreSnapshot, ColumnAnchorRestoreTarget, ColumnNavigator,
    ColumnNavigatorSnapshot, ColumnSelectOutcome, ColumnState, DEFAULT_SEARCH_DEBOUNCE_MS,
    DirectoryMountContext, FieldDisplayValue, ListColumnPreferences, ListColumnSpec,
    ListColumnsLayoutSnapshot, MAX_COLUMN_ANCHOR_RESTORE_ROUNDS, MAX_COLUMN_CHECKPOINTS,
    MAX_RESIDENT_PAGES, MAX_SEARCH_CHECKPOINTS, MediaRef, OpenedColumnRequest,
    PageRequestDirection, RandomOrderRuleDescriptor, ReadyColumnAnchor, RefreshNotice,
    RenderedRowGroup, ResidentPage, RowBinding, RowFieldValue, SearchReadinessPhase,
    SearchRestoreContext, SearchUiState, SectionSnapshot, SortDirection, VIEW_PAGE_SIZE,
    ViewCapabilities, ViewFact, ViewIntent, ViewMetric, ViewPhase, ViewReference, ViewReply,
    ViewRow, ViewSession, ViewSnapshot, ViewWork, build_batch_view_context,
    build_batch_works_view_spec, column_directory_identity_key, compute_rendered_groups,
    evaluate_rating_predicate_match, query_depends_on_rating, random_order_rule_key,
    random_order_rules_for_spec, random_seed_fingerprint,
};
pub use workspace::{
    ComputedDivider, ComputedLayout, ComputedPaneLayout, DEFAULT_DIVIDER_DEBOUNCE_MS,
    DEFAULT_EQUAL_RATIO, DEFAULT_MIN_MEDIA_WIDTH, DEFAULT_MIN_PANE_HEIGHT, DEFAULT_MIN_VIEW_WIDTH,
    DEFAULT_VIEW_PLAYER_RATIO, DEFAULT_ZOOM_DEBOUNCE_MS, DegradationState, DirectiveKind, DropEdge,
    FixedBottomEntry, FixedBottomEntryKind, JobsBadge, LayoutChrome, MediaPaneBinding,
    MediaPaneState, Pane, PaneDegradation, PaneInspectorSelection, PaneKind, PaneNode, Rect,
    SplitAxis, StackedSubtree, TAB_IMPORTED_FILE, TAB_NATIVE, TAB_RATED, TAB_RECENT_IMPORTS,
    TAB_SIMILAR, TAB_STASH, TAB_SUBSCRIPTIONS, TabKind, ViewPaneContext, ViewPaneState,
    WorkspaceDebounceSlot, WorkspaceFact, WorkspaceIntent, WorkspaceMetric, WorkspaceReply,
    WorkspaceSession, WorkspaceSnapshot, WorkspaceTab, WorkspaceWork, compute_layout,
    compute_layout_with_stacks,
};
