//! Management operations state machines: `SubscriptionOps`, `RouteOps`, and `ActivitySession`.

pub mod activity;
pub mod routes;
pub mod subscriptions;

pub use activity::{
    ActivityFact, ActivityIntent, ActivityMetric, ActivityReply, ActivitySession, ActivitySnapshot,
    ActivityWork, BatchResultEntry, BatchResultOutcome, BatchViewStatus, JobObservationKey,
    JobProgressView, JobRowState, JobTargetRowState, OBSERVATION_STALE_AFTER_MS,
    ObservationWatermark, ObservedJobState, ResultsCoverage, StageMeterView, TotalKind,
    ViewThisBatchState, WaitingReason,
};
pub use routes::{
    EffectiveRouteDisplay, EffectiveRouteSource, RouteCatalogSnapshot, RouteChoiceValue,
    RouteNodeDisplay, RouteOps, RouteOpsFact, RouteOpsIntent, RouteOpsMetric, RouteOpsReply,
    RouteOpsSnapshot, RouteOpsWork, RoutePoolDisplay, RouteSubscriptionDisplay,
    mask_route_subscription_label, resolve_effective_route,
};
pub use subscriptions::{
    PaidSyncApplyReceiptState, PaidSyncItemStatus, PaidSyncPreviewItemState, PaidSyncPreviewState,
    PaidSyncReconcileItemState, PaidSyncReconcileOutcome, ProviderAccountOption,
    ProviderGroupState, RunNowState, SettledRunSummary, SubscriptionLiveProgress, SubscriptionOps,
    SubscriptionOpsFact, SubscriptionOpsIntent, SubscriptionOpsMetric, SubscriptionOpsReply,
    SubscriptionOpsSnapshot, SubscriptionOpsWork, SubscriptionRowState,
    validate_subscription_draft,
};
