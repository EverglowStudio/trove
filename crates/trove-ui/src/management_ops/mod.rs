//! Management operations state machines: `SubscriptionOps`, `RouteOps`, and `ActivitySession`.

pub mod activity;
pub mod portable;
pub mod routes;
pub mod subscriptions;

pub use portable::{
    ManagementTransportExecutor, ManagementTransportKind, ManagementTransportRequest,
    ManagementTransportResponse, PortableClockFn, PortableManagementCore,
    PortableManagementSnapshot, classify_activity_work, classify_route_work,
    classify_subscription_work, default_portable_unix_ms, sanitize_activity_reply,
    sanitize_management_error, sanitize_management_error_id, sanitize_route_reply,
    sanitize_subscription_reply, static_management_error_message,
};

pub use activity::{
    ActivityFact, ActivityIntent, ActivityMetric, ActivityReply, ActivitySession, ActivitySnapshot,
    ActivityWork, BatchResultEntry, BatchResultOutcome, BatchResultsSummary, BatchViewStatus,
    JobObservationKey, JobProgressView, JobRowState, JobTargetRowState,
    MAX_WATCH_RECONNECT_ATTEMPTS, OBSERVATION_STALE_AFTER_MS, ObservationGuard,
    ObservationLifecycleStatus, ObservationWatermark, ObservedJobState, ResultsCoverage,
    StageMeterView, TotalKind, ViewThisBatchState, WaitingReason,
};
pub use routes::{
    EffectiveRouteDisplay, EffectiveRouteSource, RouteCatalogSnapshot, RouteChoiceValue,
    RouteNodeDisplay, RouteOps, RouteOpsFact, RouteOpsIntent, RouteOpsMetric, RouteOpsReply,
    RouteOpsSnapshot, RouteOpsWork, RoutePoolDisplay, RouteSubscriptionDisplay,
    mask_route_subscription_label, resolve_effective_route,
};
pub use subscriptions::{
    CANONICAL_OBSERVATION_NAMESPACE, PaidSyncApplyReceiptState, PaidSyncItemStatus,
    PaidSyncPreviewItemState, PaidSyncPreviewState, PaidSyncReconcileItemState,
    PaidSyncReconcileOutcome, ProviderAccountOption, ProviderGroupState, RunNowState,
    SettledRunSummary, SubscriptionLiveProgress, SubscriptionOps, SubscriptionOpsFact,
    SubscriptionOpsIntent, SubscriptionOpsMetric, SubscriptionOpsReply, SubscriptionOpsSnapshot,
    SubscriptionOpsWork, SubscriptionRowState, validate_subscription_draft,
};
