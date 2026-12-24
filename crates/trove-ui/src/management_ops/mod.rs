//! Management operations state machines: `SubscriptionOps`, `RouteOps`, and `ActivitySession`.

pub mod activity;
pub mod routes;
pub mod subscriptions;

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
