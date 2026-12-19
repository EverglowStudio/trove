//! Unix-only Chrome Native Messaging handoff. No durable state or provider work.
#![cfg(unix)]

mod bridge;
mod bridge_client;
mod client;
mod credential_status;
mod credential_status_client;
mod credential_watch;
mod credential_watch_client;
mod framing;
mod host;
mod local;
mod media_selection;
mod wire;

pub use bridge::{
    BRIDGE_STATE_FRESHNESS_MS, BRIDGE_STATE_HEARTBEAT_MS, BridgeAction, BridgeAttachFrame,
    BridgeAttachKind, BridgeErrorCode, BridgeEtaKind, BridgeJobAction, BridgeJobState,
    BridgeJobStatus, BridgeJobTarget, BridgeNode, BridgeNodeKind, BridgeObservationWatermark,
    BridgePluginCapability, BridgePreferencesStore, BridgeProgress, BridgeReadyAccount,
    BridgeRequestFrame, BridgeRequestKind, BridgeResponseFrame, BridgeResponseKind, BridgeResult,
    BridgeStageMeter, BridgeStateFrame, BridgeStateKind, BridgeStateSnapshot,
    BridgeSubscriptionEntry, BridgeTargetPreferences, BridgeTotalKind, CaptureAdmission,
    CaptureCancellation, CaptureCommand, CatalogDedupResult, DEFAULT_BRIDGE_JOB_TARGETS_LIMIT,
    ExternalOperationAction, ExternalOperationResult, ExternalOperationState, ExternalQuoteField,
    ExternalQuoteSummary, InitialWindow, MAX_BRIDGE_ACCOUNTS, MAX_BRIDGE_DEDUP_IDS,
    MAX_BRIDGE_JOB_TARGETS, MAX_BRIDGE_JOBS, MAX_BRIDGE_NODES, MAX_BRIDGE_PLUGINS,
    MAX_BRIDGE_STAGE_METERS, MAX_EXTERNAL_INPUT_BYTES, MAX_JOB_TARGETS_PAGE_BYTES,
    MAX_SUBSCRIPTION_TAGS, SubscriptionBlockReason, SubscriptionEligibility, SubscriptionState,
    TagMatchMode, evaluate_subscription_eligibility, fit_job_targets_page_to_budget,
    load_configured_nodes, reveal_in_finder, validate_local_date_type_path, validate_target_key,
};
pub use client::{CaptureOptions, Client, CredentialTab, Selection, TabMatch};
pub use credential_status::{
    CredentialAuthentication, CredentialBindingStatus, CredentialCollectionState,
    CredentialDelivery, CredentialHostState, CredentialMemberStatus, CredentialPhase,
    CredentialStatusFrame, CredentialStatusKind, CredentialStatusSnapshot, CredentialSyncState,
    MAX_STATUS_BINDINGS, MAX_STATUS_MEMBERS, STATUS_FRESHNESS_MS, STATUS_HEARTBEAT_MS,
};
pub use credential_watch::{
    CredentialWatchBinding, CredentialWatchChange, CredentialWatchReason, CredentialWatchSnapshot,
    CredentialWatchState, MAX_CREDENTIAL_WATCH_BINDINGS,
};
pub use framing::Pipe;
pub use host::run_host;
pub use media_selection::{MAX_SELECTED_CAPTURE_BYTES, MediaSelection};
pub use wire::Error;

use std::path::PathBuf;

pub const MAX_PROFILES: usize = 8;
pub const MAX_CLIENTS: usize = 8;
pub const MAX_CONTROL_BYTES: usize = 32 * 1024;
pub const MAX_FRAME_BYTES: usize = 557_056;
pub const MAX_TABS: usize = 128;
pub const MAX_REQUESTS: usize = 128;

#[derive(Clone)]
pub struct Config {
    pub directory: PathBuf,
    /// Exact origin, without the trailing slash supplied by Chrome's argv.
    pub extension_origin: String,
}

/// The installer may select a private directory without changing the wire.
pub fn default_directory() -> Result<PathBuf, Error> {
    let path = if let Some(path) = std::env::var_os("TROVE_BROWSER_NATIVE_DIR") {
        PathBuf::from(path)
    } else {
        PathBuf::from(std::env::var_os("HOME").ok_or(Error::InvalidRequest)?)
            .join(".trove/browser-native")
    };
    if !path.is_absolute() {
        return Err(Error::InvalidRequest);
    }
    Ok(path)
}

impl Config {
    fn validate(&self) -> Result<(), Error> {
        let id = self
            .extension_origin
            .strip_prefix("chrome-extension://")
            .ok_or(Error::InvalidRequest)?;
        if !self.directory.is_absolute()
            || id.len() != 32
            || !id.bytes().all(|b| (b'a'..=b'p').contains(&b))
        {
            return Err(Error::InvalidRequest);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
