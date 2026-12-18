//! Portable Rust UI state modules for Trove (Catalyst, Extension, Web, Electron).
//!
//! Owns business view sessions, workspace pane trees & layout solver, inspector,
//! action center & Work rating/undo, view editor & persistent random seeds,
//! thumbnail window budgets, media stage navigation & close drain, and management
//! operations (`SubscriptionOps`, `RouteOps`, `ActivitySession`) without depending
//! on Swift, React, or a specific daemon process.

#![forbid(unsafe_code)]

pub mod action_center;
pub mod connection;
pub mod driver;
pub mod error;
pub mod inspector;
pub mod management_ops;
pub mod media_stage;
pub mod thumbnails;
pub mod view_editor;
pub mod view_session;
pub mod workspace;

#[cfg(not(target_arch = "wasm32"))]
pub use action_center::JsonFileCommandStore;
pub use action_center::{
    ActionCategory, ActionCenter, ActionCenterSnapshot, ActionFact, ActionIntent, ActionMetric,
    ActionRecord, ActionReply, ActionWork, CommandPersistenceStore, CommandReceipt, CommandStatus,
    FrozenActionTarget, InMemoryCommandStore, PersistedPendingCommand, ReconcileOutcome, UndoToken,
    WorkRatingInput, is_work_rated, matches_min_stars,
};
pub use connection::{
    Capabilities, ConnectionFact, ConnectionIntent, ConnectionMetric, ConnectionPhase,
    ConnectionReply, ConnectionSession, ConnectionSnapshot, ConnectionWork, SyncCommitRecord,
    SyncCommitState, TrackedCommand,
};
pub use error::{MediaItemKind, PaneId, SplitId, TabId, UiError, UiErrorCode, ViewSessionId};
pub use inspector::{
    DisambiguationState, FrozenWriteTarget, InspectorDetail, InspectorFact, InspectorIntent,
    InspectorMemberSummary, InspectorMetric, InspectorPhase, InspectorRelation, InspectorReply,
    InspectorSession, InspectorSnapshot, InspectorTarget, InspectorWork, WorkBindingCandidate,
};
pub use management_ops::{
    ActivityFact, ActivityIntent, ActivityMetric, ActivityReply, ActivitySession, ActivitySnapshot,
    ActivityWork, BatchResultEntry, BatchResultOutcome, BatchResultsSummary, BatchViewStatus,
    EffectiveRouteDisplay, EffectiveRouteSource, JobObservationKey, JobProgressView, JobRowState,
    JobTargetRowState, MAX_WATCH_RECONNECT_ATTEMPTS, OBSERVATION_STALE_AFTER_MS,
    ObservationLifecycleStatus, ObservationWatermark, ObservedJobState, PaidSyncApplyReceiptState,
    PaidSyncItemStatus, PaidSyncPreviewItemState, PaidSyncPreviewState,
    PaidSyncReconcileItemState, PaidSyncReconcileOutcome, ProviderAccountOption,
    ProviderGroupState, ResultsCoverage, RouteCatalogSnapshot, RouteChoiceValue, RouteNodeDisplay,
    RouteOps, RouteOpsFact, RouteOpsIntent, RouteOpsMetric, RouteOpsReply, RouteOpsSnapshot,
    RouteOpsWork, RoutePoolDisplay, RouteSubscriptionDisplay, RunNowState, SettledRunSummary,
    StageMeterView, SubscriptionLiveProgress, SubscriptionOps, SubscriptionOpsFact,
    SubscriptionOpsIntent, SubscriptionOpsMetric, SubscriptionOpsReply, SubscriptionOpsSnapshot,
    SubscriptionOpsWork, SubscriptionRowState, TotalKind, ViewThisBatchState, WaitingReason,
    mask_route_subscription_label, resolve_effective_route, validate_subscription_draft,
};
pub use media_stage::{
    BoundaryNotice, MediaOpenTarget, MediaSequence, MediaStageClosePhase, MediaStageCloseReport,
    MediaStageError, MediaStageErrorKind, MediaStageFact, MediaStageIntent, MediaStageMetric,
    MediaStageReply, MediaStageSession, MediaStageSnapshot, MediaStageWork, PlaybackIntent,
    PlaybackState, SimilarClusterMediaGroup, SimilarMediaEntry, WorkMediaGroup,
};
pub use thumbnails::{
    CacheEntry, DEFAULT_CACHE_LOW_WATERMARK_BYTES, DEFAULT_MAX_ACTIVE_PLAYERS,
    DEFAULT_MAX_CACHE_BYTES, DEFAULT_MAX_CONCURRENT_DECODES, DEFAULT_MAX_DECODED_PIXEL_BYTES,
    DEFAULT_VISIBLE_OUTPUT_LEASES, MAX_RETRYABLE_DECODE_ATTEMPTS, OutputLease, ResourceBudget,
    ThumbnailDerivationKind, ThumbnailFact, ThumbnailIntent, ThumbnailKey, ThumbnailMetric,
    ThumbnailPixelTier, ThumbnailPriority, ThumbnailReply, ThumbnailRequest,
    ThumbnailWindowSession, ThumbnailWindowSnapshot, ThumbnailWork,
};
pub use view_editor::{
    ConflictResolution, EditorPermissions, OrderTargetDescription, SourceChangeImpact,
    ViewEditorFact, ViewEditorIntent, ViewEditorMetric, ViewEditorPhase, ViewEditorReply,
    ViewEditorSession, ViewEditorSnapshot, ViewEditorWork, ViewPreviewResult,
    describe_order_targets,
};
pub use view_session::{
    AvailableAction, Badge, BadgeTone, ColumnNavigator, ColumnNavigatorSnapshot,
    ColumnSelectOutcome, ColumnState, DirectoryMountContext, FieldDisplayValue,
    ListColumnPreferences, ListColumnSpec, ListColumnsLayoutSnapshot, MAX_RESIDENT_PAGES,
    MAX_SEARCH_CHECKPOINTS, MediaRef, OpenedColumnRequest, PageRequestDirection, RefreshNotice,
    ResidentPage, RowBinding, RowFieldValue, SearchReadinessPhase, SearchRestoreContext,
    SearchUiState, SectionSnapshot, VIEW_PAGE_SIZE, ViewCapabilities, ViewFact, ViewIntent,
    ViewMetric, ViewPhase, ViewReply, ViewRow, ViewSession, ViewSnapshot, ViewWork,
};
pub use workspace::{
    ComputedDivider, ComputedLayout, ComputedPaneLayout, DEFAULT_EQUAL_RATIO,
    DEFAULT_MIN_MEDIA_WIDTH, DEFAULT_MIN_PANE_HEIGHT, DEFAULT_MIN_VIEW_WIDTH,
    DEFAULT_VIEW_PLAYER_RATIO, DegradationState, DropEdge, FixedBottomEntry, FixedBottomEntryKind,
    JobsBadge, LayoutChrome, MediaPaneBinding, MediaPaneState, Pane, PaneDegradation, PaneKind,
    PaneNode, PaneInspectorSelection, Rect, SplitAxis, StackedSubtree, TAB_IMPORTED_FILE,
    TAB_NATIVE, TAB_RATED, TAB_RECENT_IMPORTS, TAB_SIMILAR, TAB_STASH, TAB_SUBSCRIPTIONS, TabKind,
    ViewPaneContext, ViewPaneState, WorkspaceFact, WorkspaceIntent, WorkspaceMetric,
    WorkspaceReply, WorkspaceSession, WorkspaceSnapshot, WorkspaceTab, WorkspaceWork,
    compute_layout, compute_layout_with_stacks,
};
