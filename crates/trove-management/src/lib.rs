//! Trove identities, explicit provider execution, and typed management transport.
#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));

    /// Reject ignored JSON fields in generated oneof messages on command boundaries.
    pub fn strict_message_field<'de, D, T>(deserializer: D) -> Result<T, D::Error>
    where
        D: serde::Deserializer<'de>,
        T: serde::Deserialize<'de>,
    {
        let mut ignored = false;
        let value = serde_ignored::deserialize(deserializer, |_| ignored = true)?;
        if ignored {
            return Err(serde::de::Error::custom("unknown command field"));
        }
        Ok(value)
    }
}
pub use proto::trove::management::v1 as api;

#[cfg(unix)]
pub mod account_inventory;
#[cfg(unix)]
pub mod account_private;
#[cfg(unix)]
pub mod browser_credentials;
#[cfg(unix)]
pub mod browser_watch;
#[cfg(unix)]
pub mod enrichment;
#[cfg(unix)]
mod error;
#[cfg(unix)]
pub mod external;
#[cfg(unix)]
mod integration_wire;
#[cfg(unix)]
pub mod maintenance;
#[cfg(unix)]
pub mod media_schedule;
#[cfg(unix)]
pub mod placement;
#[cfg(unix)]
pub mod progress_meter;
#[cfg(unix)]
pub(crate) mod quality_index;
#[cfg(unix)]
pub mod query;
#[cfg(unix)]
pub mod recently_deleted;

/// Sample the wall-clock Unix timestamp (ms) at the authorized management runtime boundary.
pub fn runtime_unix_ms() -> Option<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis()
        .try_into()
        .ok()
}
#[cfg(unix)]
pub mod remote;
#[cfg(unix)]
pub mod rpc;
#[cfg(unix)]
mod runtime;
#[cfg(unix)]
pub mod scratch;
#[cfg(unix)]
pub mod session;
#[cfg(unix)]
pub mod similar_media;
#[cfg(unix)]
mod skips;
#[cfg(unix)]
mod store;
#[cfg(unix)]
pub use error::{Error, Failure, Result};
#[cfg(unix)]
pub use query::{PageMetadataQuery, PageMetadataReceipt};
#[cfg(unix)]
pub use recently_deleted::{
    ActiveDeletionSuppression, DeletionSuppressionExport, DeletionSuppressionState,
    ExportedMemberClass, ExportedTrashMember, ExportedTrashOrigin, LocalPromotion,
    PromotionSourceClass, PromotionSourcePolicy, SUPPRESSION_EXPORT_FORMAT_VERSION,
    SuppressionMismatch, SuppressionReplayReport, SuppressionScope, SuppressionVerificationReport,
    UnmappedDeletionEntry, WorkMemberPromotionResult, WorkPromotionCrashPoint,
    WorkPromotionOutcome, WorkPromotionRequest,
};
#[cfg(unix)]
pub use runtime::operations::results::{
    classify_result_outcome, summarize_job_results, summarize_job_results_with_total,
};
#[cfg(unix)]
pub use runtime::scheduler::publications::{
    LOCAL_OBSERVATION_SCHEMA_VERSION, LocalObservation, LocalPublicMetadataInput,
    MAX_LOCAL_COMPANION_BYTES, parse_local_public_metadata,
    verify_local_observation_companion_hash,
};
#[cfg(unix)]
pub use runtime::subscription_pull;
#[cfg(unix)]
pub use runtime::versions::{
    DiscoverySourceStats, DiscoveryStats, DiscoveryStatsRow, ExecutorVersion, ExecutorVersions,
    PluginCapacity, PluginInput, PluginVersion, PluginVersionIndex, PluginVersionIndexEntry,
    PluginVersions, StartupTimings,
};
#[cfg(unix)]
pub use runtime::{
    ActivationReport, AdoptedAccountGuard, AdoptedRunKind, CaptureWritebackPage, DrainStatus,
    Execution, HandoffQuiesceSummary, HandoffRouteSink, JobProgressStream, Management,
    OwnerLifecycle, PluginCacheSnapshot, PluginHealth, PluginObserver, WorkBodyConflictResolution,
    provider_views_from_plugins,
};
#[cfg(unix)]
pub use store::{ManagementStore, jobs::JobBindingInfo};

#[cfg(unix)]
pub use store::records::{
    ActiveRunCredentialProof, AutoCancelState, AutoCancelTermsSummary, InventoryAssociationMeta,
    InventoryAssociationOwnership, InventoryAutoCancelReservation, KIND_INVENTORY_ASSOCIATION_META,
    KIND_INVENTORY_AUTO_CANCEL, KIND_LOCAL_MEMBER_IDENTITY,
    KIND_SUBSCRIPTION_PROJECTION_QUARANTINE, KIND_SUBSCRIPTION_RUNTIME_EXT, LastRunExecutionProof,
    PendingFilterRebind, PersistedLocalMember, QuarantinedTarget, SubscriptionProjectionQuarantine,
    SubscriptionRuntimeExt,
};
#[cfg(unix)]
pub use store::subscriptions::{PullSubscriptionAssignment, SubscriptionDigestRow};
#[cfg(all(test, unix))]
mod rolling_upgrade_contracts;
#[cfg(all(test, unix))]
mod w2s_contracts;
#[cfg(all(test, unix))]
mod w3a_contracts;
