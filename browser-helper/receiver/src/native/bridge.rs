//! Multi-node native bridge state, target preferences, subscription eligibility,
//! and interactive extension <-> host bridge request/response contracts.

use std::{
    collections::HashSet,
    fs::OpenOptions,
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use trove_browser_contract::{Capture, http_url, text};
use trove_core::library::catalog::import_status::{ImportMatch, ImportProbe};

use super::{Error, MAX_CONTROL_BYTES, MAX_FRAME_BYTES, wire};

pub(super) mod capture;
pub(super) mod receipt;

pub const MAX_BRIDGE_NODES: usize = 32;
pub const MAX_BRIDGE_PLUGINS: usize = 64;
pub const MAX_BRIDGE_ACCOUNTS: usize = 64;
pub const MAX_BRIDGE_JOBS: usize = 64;
pub const MAX_BRIDGE_JOB_TARGETS: usize = 64;
pub const DEFAULT_BRIDGE_JOB_TARGETS_LIMIT: u32 = 32;
pub const MAX_JOB_TARGETS_PAGE_BYTES: usize = MAX_CONTROL_BYTES;
pub const MAX_BRIDGE_STAGE_METERS: usize = 8;
pub const MAX_BRIDGE_DEDUP_IDS: usize = 128;
pub const MAX_SUBSCRIPTION_TAGS: usize = 64;
pub const MAX_EXTERNAL_INPUT_BYTES: usize = 16 * 1024;
pub const BRIDGE_STATE_FRESHNESS_MS: u64 = 30_000;
pub const BRIDGE_STATE_HEARTBEAT_MS: u64 = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeNodeKind {
    Local,
    Remote,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgePluginCapability {
    pub plugin_id: String,
    #[serde(default)]
    pub supports_capture: bool,
    #[serde(default)]
    pub supports_subscription: bool,
    #[serde(default)]
    pub supports_initial_window: bool,
    #[serde(default)]
    pub supports_tags: bool,
    #[serde(default)]
    pub supports_partial_selection: bool,
    /// Per-provider route readiness projected from `GetSubscriptionCapabilities`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_unavailable_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub can_schedule: Option<bool>,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeReadyAccount {
    pub account_id: String,
    pub provider: String,
    pub label: String,
    pub remote_id: String,
    pub ready: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_phase: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeNode {
    pub node_id: String,
    pub label: String,
    pub kind: BridgeNodeKind,
    pub online: bool,
    #[serde(default)]
    pub has_scheduler: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_workspace_id: Option<String>,
    #[serde(default)]
    pub route_modes: Vec<String>,
    #[serde(default)]
    pub default_route_mode: Option<String>,
    #[serde(default)]
    pub plugins: Vec<BridgePluginCapability>,
    #[serde(default)]
    pub ready_accounts: Vec<BridgeReadyAccount>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionBlockReason {
    NoRemoteNode,
    UnknownNode,
    LocalOnly,
    Offline,
    MissingScheduler,
    ProviderCannotSchedule,
    MissingPlugin,
    MissingRoute,
    NoReadyAccount,
    AmbiguousAccount,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionEligibility {
    pub eligible: bool,
    pub target_node_id: Option<String>,
    pub target_node_label: Option<String>,
    pub block_reason: Option<SubscriptionBlockReason>,
    pub resolved_account_id: Option<String>,
    pub candidate_accounts: Vec<BridgeReadyAccount>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeTargetPreferences {
    /// Remembered one-time capture target (local OR paired remote).
    #[serde(default)]
    pub capture_target_node_id: Option<String>,
    /// Independently remembered subscription target (paired remote only).
    #[serde(default)]
    pub subscription_target_node_id: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeJobState {
    #[default]
    Unknown,
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
    Paused,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeTotalKind {
    #[default]
    Unknown,
    Exact,
    Estimated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeEtaKind {
    Exact,
    Estimated,
    Unknown,
    Estimating,
    Stalled,
    Paused,
    Queued,
    Backoff,
    Disconnected,
    Reused,
    Done,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeObservationWatermark {
    #[serde(default)]
    pub attempt: u64,
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub sequence: u64,
    #[serde(default)]
    pub stage_instance: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub observation_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeStageMeter {
    pub phase: String,
    pub unit: String,
    #[serde(default)]
    pub stage_instance: u64,
    #[serde(default)]
    pub completed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    #[serde(default)]
    pub total_kind: BridgeTotalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_kind: Option<BridgeEtaKind>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub eta_basis: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_reason: Option<String>,
    #[serde(default)]
    pub bytes_retried: u64,
}

fn default_media_kind() -> String {
    "other".to_owned()
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeJobTarget {
    pub target_key: String,
    pub name: String,
    #[serde(default = "default_media_kind")]
    pub media_kind: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub directory: bool,
    pub phase: String,
    #[serde(default)]
    pub stage_instance: u64,
    pub unit: String,
    #[serde(default)]
    pub completed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    #[serde(default)]
    pub total_kind: BridgeTotalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_kind: Option<BridgeEtaKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_basis: Option<String>,
    #[serde(default)]
    pub status: BridgeJobState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_reason: Option<String>,
    #[serde(default)]
    pub bytes_retried: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub sealed: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub projected: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub excluded: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub observation_stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark: Option<BridgeObservationWatermark>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_meters: Vec<BridgeStageMeter>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CaptureAdmission {
    Unsent,
    Rejected,
    Submitted,
    Admitted,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CaptureCancellation {
    Cancelled,
    AlreadySettled,
    Unknown,
    Failed,
}

/// Only identifiers, bounded classifications and monotonic durations cross this boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureCommand {
    pub command_id: String,
    pub admission: CaptureAdmission,
    pub source_ms: Option<u64>,
    pub submit_ms: Option<u64>,
    pub start_ms: Option<u64>,
    pub cancel_ms: Option<u64>,
    pub cancellation: Option<CaptureCancellation>,
    pub error: Option<BridgeErrorCode>,
    pub error_id: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeProgress {
    pub attempt: Option<u64>,
    pub sequence: Option<u64>,
    pub targets_final: bool,
    pub estimated: bool,
    pub source_bytes: Option<u64>,
    pub source_total: Option<u64>,
    pub source_estimated: bool,
    pub error_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_instance: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark: Option<BridgeObservationWatermark>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_kind: Option<BridgeTotalKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_percent: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_kind: Option<BridgeEtaKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_basis: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_reason: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub bytes_retried: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub observation_stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub targets_known: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub targets_done: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sample_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_meters: Vec<BridgeStageMeter>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeJobStatus {
    pub command_id: String,
    pub node_id: String,
    pub provider: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    pub state: BridgeJobState,
    pub phase: String,
    #[serde(default)]
    pub percent: Option<u8>,
    #[serde(default)]
    pub bytes_done: u64,
    #[serde(default)]
    pub bytes_total: Option<u64>,
    #[serde(default)]
    pub speed_bps: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_kind: Option<BridgeEtaKind>,
    #[serde(default)]
    pub items_done: u32,
    #[serde(default)]
    pub items_total: u32,
    #[serde(default)]
    pub error_code: Option<String>,
    #[serde(default)]
    pub can_retry: bool,
    #[serde(default)]
    pub can_cancel: bool,
    #[serde(default)]
    pub can_pause: bool,
    #[serde(default)]
    pub can_resume: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_by_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces_command_id: Option<String>,
    /// Optional local `date-type` filesystem path for completed local items.
    #[serde(default)]
    pub local_date_type_path: Option<String>,
    /// When the bridge first observed this revision, not a server write timestamp.
    pub updated_at_ms: u64,
    pub progress: BridgeProgress,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<BridgeJobTarget>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_more_targets: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_target_cursor: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeStateSnapshot {
    #[serde(default)]
    pub host_connected: bool,
    #[serde(default)]
    pub nodes: Vec<BridgeNode>,
    #[serde(default)]
    pub preferences: BridgeTargetPreferences,
    #[serde(default)]
    pub jobs: Vec<BridgeJobStatus>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeStateFrame {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: BridgeStateKind,
    pub browser_id: String,
    pub host_instance_id: String,
    pub sequence: u64,
    pub issued_at_ms: u64,
    pub expires_at_ms: u64,
    pub state: BridgeStateSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BridgeStateKind {
    #[serde(rename = "bridge_state")]
    BridgeState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeJobAction {
    Cancel,
    Retry,
    Pause,
    Resume,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TagMatchMode {
    #[default]
    All,
    Any,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionState {
    NotSubscribed,
    Active,
    Paused,
}

/// Initial backfill window for a new subscription, aligned with
/// `SubscriptionConfig.initial_window` (`"current_month" | "current_year" | {"since":"<rfc3339>"} | "all" | "head_only"`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InitialWindow {
    #[default]
    CurrentMonth,
    CurrentYear,
    All,
    HeadOnly,
    Since(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeSubscriptionEntry {
    pub status: SubscriptionState,
    pub node_id: String,
    pub subscription_id: Option<String>,
    pub revision: Option<String>,
    pub account_id: Option<String>,
    #[serde(default)]
    pub include_tags: Vec<String>,
    #[serde(default)]
    pub include_tag_mode: TagMatchMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_window: Option<InitialWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_quality: Option<String>,
    #[serde(default)]
    pub last_run_state: Option<String>,
    #[serde(default)]
    pub last_run_at_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogDedupResult {
    pub target_node_id: String,
    pub provider: String,
    #[serde(default)]
    pub existing_work_ids: Vec<String>,
    #[serde(default)]
    pub existing_media_ids: Vec<String>,
    /// Source-only registrations whose Catalog publication is not yet confirmed (advisory only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub registered_work_ids: Vec<String>,
    /// Source-only media registrations whose Catalog publication is not yet confirmed (advisory only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub registered_media_ids: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalOperationState {
    Selected,
    Quoted,
    DispatchFenced,
    Accepted,
    NeedConfirm,
    Rejected,
    NotSent,
    Unknown,
    Withdrawn,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalQuoteField {
    pub label: String,
    pub value: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalQuoteSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<ExternalQuoteField>,
    /// True only when verified displayable paid/confirmation terms bound to this exact quote revision were extracted.
    #[serde(default)]
    pub preview_complete: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalOperationResult {
    pub target_node_id: String,
    pub provider: String,
    pub operation_id: String,
    pub command_id: String,
    pub revision: u64,
    pub state: ExternalOperationState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote: Option<ExternalQuoteSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_file_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default)]
    pub cancel_requested: bool,
    #[serde(default)]
    pub locally_drained: bool,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalOperationAction {
    Select {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route_mode: Option<String>,
        target: String,
        action_kind: String,
        /// Raw JSON bytes produced by the originating provider (forwarded verbatim, never re-wrapped).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selection_json: Option<String>,
        /// Alias for raw selection JSON bytes (forwarded verbatim, never re-wrapped).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_json: Option<String>,
        /// Producing provider identity when handing off selected material across providers.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_provider: Option<String>,
        /// Producing provider's account ID when handing off selected material across providers.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_account_id: Option<String>,
        /// Producing provider's source remote key when distinct from `target`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_source_target: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        work_external_id: Option<String>,
        // Decode omissions as invalid values so the bridge can reject just this request.
        // Validation requires a nonempty name and version 1 for each format.
        #[serde(default)]
        source_format_name: String,
        #[serde(default)]
        source_format_version: u32,
        #[serde(default)]
        selection_format_name: String,
        #[serde(default)]
        selection_format_version: u32,
        #[serde(default)]
        selected_ref_format_name: String,
        #[serde(default)]
        selected_ref_format_version: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selected_key: Option<String>,
    },
    Quote {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        operation_id: String,
        expected_revision: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route_mode: Option<String>,
    },
    Confirm {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        operation_id: String,
        expected_revision: u64,
        accept_exact_request: bool,
    },
    Dispatch {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        operation_id: String,
        expected_revision: u64,
        confirmation_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route_mode: Option<String>,
    },
    Get {
        operation_id: String,
    },
    List {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_provider: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_source_target: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
    },
    Inspect {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        operation_id: String,
        expected_revision: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route_mode: Option<String>,
    },
    Cancel {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        operation_id: String,
        expected_revision: u64,
    },
    Publish {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        operation_id: String,
        expected_revision: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ready_digest: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route_mode: Option<String>,
    },
}

impl ExternalOperationAction {
    /// Returns `true` for steps that commit explicit user consent, dispatch an
    /// external request, or publish a ready version into the library.
    pub fn is_mutating(&self) -> bool {
        matches!(
            self,
            Self::Confirm { .. } | Self::Dispatch { .. } | Self::Publish { .. }
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeErrorCode {
    Expired,
    InvalidRequest,
    HostUnavailable,
    NodeOffline,
    LocalOnly,
    MissingScheduler,
    MissingPlugin,
    MissingRoute,
    NoReadyAccount,
    AmbiguousAccount,
    Conflict,
    NotFound,
    Unconfirmed,
    Failed,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BridgeAction {
    GetBridgeState,
    SetCaptureMetrics {
        enabled: bool,
    },
    DrainCaptureMetrics {},
    CaptureStep {
        #[serde(deserialize_with = "capture::decode")]
        input: Option<Box<capture::Update>>,
    },
    CompareReceipts {
        previous: receipt::Version,
        incoming: receipt::Version,
    },
    SetTargetPreferences {
        #[serde(default)]
        capture_target_node_id: Option<String>,
        #[serde(default)]
        subscription_target_node_id: Option<String>,
    },
    GetJob {
        node_id: String,
        command_id: String,
    },
    LoadJobTargets {
        node_id: String,
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
    },
    SubmitCapture {
        command_ids: Vec<String>,
        target_node_id: String,
        #[serde(default)]
        route_mode: Option<String>,
        capture: Box<Capture>,
    },
    CheckImports {
        target_node_id: String,
        provider: String,
        probes: Vec<ImportProbe>,
    },
    CheckCatalogDedup {
        target_node_id: String,
        provider: String,
        #[serde(default)]
        work_external_ids: Vec<String>,
        #[serde(default)]
        media_external_ids: Vec<String>,
    },
    JobAction {
        node_id: String,
        command_id: String,
        job_action: BridgeJobAction,
    },
    LocateLocalItem {
        path: String,
    },
    QuerySubscription {
        #[serde(default)]
        target_node_id: Option<String>,
        provider: String,
        canonical_creator_id: String,
    },
    CreateSubscription {
        target_node_id: String,
        provider: String,
        canonical_creator_id: String,
        #[serde(default)]
        display_name: Option<String>,
        #[serde(default)]
        account_id: Option<String>,
        #[serde(default)]
        initial_window: InitialWindow,
        #[serde(default)]
        include_tags: Vec<String>,
        #[serde(default)]
        include_tag_mode: TagMatchMode,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        video_quality: Option<String>,
    },
    UpdateSubscription {
        target_node_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider: Option<String>,
        subscription_id: String,
        expected_revision: String,
        #[serde(default)]
        include_tags: Vec<String>,
        #[serde(default)]
        include_tag_mode: TagMatchMode,
        #[serde(default)]
        enabled: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        video_quality: Option<String>,
    },
    ExternalOperation {
        target_node_id: String,
        provider: String,
        operation: ExternalOperationAction,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeRequestFrame {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: BridgeRequestKind,
    pub request_id: String,
    pub action: BridgeAction,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BridgeRequestKind {
    #[serde(rename = "bridge_request")]
    BridgeRequest,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum BridgeResult {
    CaptureMetricsConsent {
        enabled: bool,
    },
    CaptureMetrics {
        events: Vec<capture::Metric>,
        dropped: u64,
    },
    CaptureDecision {
        decision: Box<capture::Decision>,
    },
    ReceiptProgress {
        progress: receipt::Progress,
    },
    BridgeState {
        state: BridgeStateSnapshot,
    },
    Preferences {
        preferences: BridgeTargetPreferences,
    },
    CaptureReport {
        target_node_id: String,
        capture_id: String,
        received_at_ms: u64,
        plan_ms: u64,
        elapsed_ms: u64,
        artifact_digest: Option<String>,
        commands: Vec<CaptureCommand>,
    },
    ImportStatus {
        matches: Vec<ImportMatch>,
    },
    CatalogDedup {
        dedup: CatalogDedupResult,
    },
    JobUpdated {
        job: BridgeJobStatus,
    },
    JobTargetsPage {
        node_id: String,
        command_id: String,
        #[serde(default)]
        targets: Vec<BridgeJobTarget>,
        #[serde(default)]
        has_more_targets: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_target_cursor: Option<String>,
    },
    Located {
        path: String,
    },
    SubscriptionStatus {
        eligibility: SubscriptionEligibility,
        subscription: Option<BridgeSubscriptionEntry>,
    },
    SubscriptionUpdated {
        subscription: BridgeSubscriptionEntry,
    },
    ExternalOperation {
        result: ExternalOperationResult,
    },
    ExternalOperations {
        operations: Vec<ExternalOperationResult>,
    },
    ExternalOperationUncertain {
        target_node_id: String,
        provider: String,
        operation_id: String,
        command_id: String,
        external_op: String,
        code: BridgeErrorCode,
    },
    Error {
        code: BridgeErrorCode,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        block_reason: Option<SubscriptionBlockReason>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeResponseFrame {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: BridgeResponseKind,
    pub request_id: String,
    pub result: BridgeResult,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BridgeResponseKind {
    #[serde(rename = "bridge_response")]
    BridgeResponse,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeAttachFrame {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: BridgeAttachKind,
    pub controller_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_instance_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BridgeAttachKind {
    #[serde(rename = "bridge_attach")]
    BridgeAttach,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BridgeAttachAck {
    pub controller_id: String,
    pub error: Option<Error>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BridgeStateAck {
    pub host_instance_id: String,
    pub sequence: u64,
    pub error: Option<Error>,
}

/// Evaluate whether a subscription for `provider` can be managed/created on the
/// selected (or remembered) remote node. Local nodes are never eligible for
/// subscription execution in this phase.
pub fn evaluate_subscription_eligibility(
    nodes: &[BridgeNode],
    preferred_target_node_id: Option<&str>,
    provider: &str,
    explicit_account_id: Option<&str>,
) -> SubscriptionEligibility {
    let remotes: Vec<&BridgeNode> = nodes
        .iter()
        .filter(|node| node.kind == BridgeNodeKind::Remote)
        .collect();

    if let Some(target_id) = preferred_target_node_id {
        if let Some(node) = nodes.iter().find(|n| n.node_id == target_id) {
            return evaluate_node_for_subscription(node, provider, explicit_account_id);
        }
        return SubscriptionEligibility {
            eligible: false,
            target_node_id: Some(target_id.to_owned()),
            target_node_label: None,
            block_reason: Some(SubscriptionBlockReason::UnknownNode),
            resolved_account_id: None,
            candidate_accounts: Vec::new(),
        };
    }

    if remotes.is_empty() {
        return SubscriptionEligibility {
            eligible: false,
            target_node_id: None,
            target_node_label: None,
            block_reason: Some(SubscriptionBlockReason::NoRemoteNode),
            resolved_account_id: None,
            candidate_accounts: Vec::new(),
        };
    }

    // Prefer an already-eligible online remote when no explicit target was supplied.
    for remote in &remotes {
        let candidate = evaluate_node_for_subscription(remote, provider, explicit_account_id);
        if candidate.eligible {
            return candidate;
        }
    }
    evaluate_node_for_subscription(remotes[0], provider, explicit_account_id)
}

fn evaluate_node_for_subscription(
    node: &BridgeNode,
    provider: &str,
    explicit_account_id: Option<&str>,
) -> SubscriptionEligibility {
    let blocked = |reason: SubscriptionBlockReason, candidates: Vec<BridgeReadyAccount>| {
        SubscriptionEligibility {
            eligible: false,
            target_node_id: Some(node.node_id.clone()),
            target_node_label: Some(node.label.clone()),
            block_reason: Some(reason),
            resolved_account_id: None,
            candidate_accounts: candidates,
        }
    };
    if node.kind == BridgeNodeKind::Local {
        return blocked(SubscriptionBlockReason::LocalOnly, Vec::new());
    }
    if !node.online {
        return blocked(SubscriptionBlockReason::Offline, Vec::new());
    }
    if !node.has_scheduler {
        return blocked(SubscriptionBlockReason::MissingScheduler, Vec::new());
    }
    let Some(plugin) = node
        .plugins
        .iter()
        .find(|plugin| plugin.plugin_id == provider && plugin.supports_subscription)
    else {
        return blocked(SubscriptionBlockReason::MissingPlugin, Vec::new());
    };
    if node.route_modes.is_empty() || plugin.route_ready == Some(false) {
        return blocked(SubscriptionBlockReason::MissingRoute, Vec::new());
    }
    let ready: Vec<BridgeReadyAccount> = node
        .ready_accounts
        .iter()
        .filter(|account| account.provider == provider && account.ready && account.enabled)
        .cloned()
        .collect();
    if ready.is_empty() {
        return blocked(SubscriptionBlockReason::NoReadyAccount, Vec::new());
    }
    // Honor explicit provider capability denial (`can_schedule == false`) as authoritative.
    if plugin.can_schedule == Some(false) {
        return blocked(SubscriptionBlockReason::ProviderCannotSchedule, ready);
    }
    if let Some(requested) = explicit_account_id {
        if ready.iter().any(|account| account.account_id == requested) {
            return SubscriptionEligibility {
                eligible: true,
                target_node_id: Some(node.node_id.clone()),
                target_node_label: Some(node.label.clone()),
                block_reason: None,
                resolved_account_id: Some(requested.to_owned()),
                candidate_accounts: ready,
            };
        }
        return blocked(SubscriptionBlockReason::NoReadyAccount, ready);
    }
    if ready.len() == 1 {
        let resolved = ready[0].account_id.clone();
        return SubscriptionEligibility {
            eligible: true,
            target_node_id: Some(node.node_id.clone()),
            target_node_label: Some(node.label.clone()),
            block_reason: None,
            resolved_account_id: Some(resolved),
            candidate_accounts: ready,
        };
    }
    blocked(SubscriptionBlockReason::AmbiguousAccount, ready)
}

impl BridgeErrorCode {
    pub fn from_block_reason(reason: SubscriptionBlockReason) -> Self {
        match reason {
            SubscriptionBlockReason::NoRemoteNode | SubscriptionBlockReason::LocalOnly => {
                Self::LocalOnly
            }
            SubscriptionBlockReason::UnknownNode => Self::NotFound,
            SubscriptionBlockReason::Offline => Self::NodeOffline,
            SubscriptionBlockReason::MissingScheduler
            | SubscriptionBlockReason::ProviderCannotSchedule => Self::MissingScheduler,
            SubscriptionBlockReason::MissingPlugin => Self::MissingPlugin,
            SubscriptionBlockReason::MissingRoute => Self::MissingRoute,
            SubscriptionBlockReason::NoReadyAccount => Self::NoReadyAccount,
            SubscriptionBlockReason::AmbiguousAccount => Self::AmbiguousAccount,
        }
    }
}

impl BridgeResponseFrame {
    pub fn error(
        request_id: &str,
        code: BridgeErrorCode,
        block_reason: Option<SubscriptionBlockReason>,
    ) -> Self {
        Self {
            version: 1,
            kind: BridgeResponseKind::BridgeResponse,
            request_id: request_id.to_owned(),
            result: BridgeResult::Error { code, block_reason },
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        if self.version != 1 {
            return Err(Error::InvalidRequest);
        }
        wire::uuid(&self.request_id)?;
        match &self.result {
            BridgeResult::JobTargetsPage {
                node_id,
                command_id,
                targets,
                has_more_targets,
                next_target_cursor,
            } => {
                validate_job_targets_page(
                    node_id,
                    command_id,
                    targets,
                    *has_more_targets,
                    next_target_cursor.as_deref(),
                )?;
                if serde_json::to_vec(self)
                    .map_err(|_| Error::InvalidRequest)?
                    .len()
                    > MAX_JOB_TARGETS_PAGE_BYTES
                {
                    return Err(Error::ResourceExhausted);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// Matches `trove-management`'s exact 64-char lowercase hex target key / cursor format.
pub fn validate_target_key(value: &str) -> Result<(), Error> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

/// Fit a paginated target list into a single native-messaging response frame
/// bounded by `byte_budget` (clamped to `MAX_JOB_TARGETS_PAGE_BYTES`).
///
/// Enforces exact pagination invariants:
/// - `after_cursor` (if supplied) must be a valid 64-char lowercase hex target key,
///   and every target's `target_key` must be a valid 64-char lowercase hex key strictly
///   greater than `after_cursor` and strictly increasing across `targets`.
/// - When `original_has_more` is `true`, `targets` must be non-empty and
///   `original_next_cursor` must be `Some` valid 64-hex key matching the last target's
///   `target_key`. When `original_has_more` is `false`, `original_next_cursor` must be `None`.
/// - When `targets` exceeds the frame budget or `MAX_BRIDGE_JOB_TARGETS`, the largest
///   non-empty prefix that fits is returned with `has_more_targets = true` and
///   `next_target_cursor` set to the last kept target's `target_key`.
/// - If `targets` is non-empty and even the first target cannot fit within `budget`,
///   returns `Err(Error::ResourceExhausted)` rather than emitting an invalid empty page.
#[allow(clippy::too_many_arguments)]
pub fn fit_job_targets_page_to_budget(
    request_id: &str,
    node_id: String,
    command_id: String,
    after_cursor: Option<&str>,
    targets: Vec<BridgeJobTarget>,
    original_has_more: bool,
    original_next_cursor: Option<String>,
    byte_budget: usize,
) -> Result<BridgeResponseFrame, Error> {
    wire::uuid(request_id)?;
    validate_id(&node_id)?;
    validate_id(&command_id)?;
    if let Some(cursor) = after_cursor {
        validate_target_key(cursor)?;
    }
    let mut prev_key = after_cursor;
    for target in &targets {
        validate_target_key(&target.target_key)?;
        if let Some(prev) = prev_key
            && target.target_key.as_str() <= prev
        {
            return Err(Error::InvalidRequest);
        }
        prev_key = Some(target.target_key.as_str());
        validate_bridge_target(target)?;
    }
    if original_has_more {
        let last_key = targets
            .last()
            .map(|t| t.target_key.as_str())
            .ok_or(Error::InvalidRequest)?;
        let cursor = original_next_cursor
            .as_deref()
            .ok_or(Error::InvalidRequest)?;
        validate_target_key(cursor)?;
        if cursor != last_key {
            return Err(Error::InvalidRequest);
        }
    } else if original_next_cursor.is_some() {
        return Err(Error::InvalidRequest);
    }

    let budget = byte_budget.min(MAX_JOB_TARGETS_PAGE_BYTES);
    let max_count = targets.len().min(MAX_BRIDGE_JOB_TARGETS);
    let build = |keep: usize| {
        let truncated = keep < targets.len();
        let kept = targets[..keep].to_vec();
        let has_more_targets = truncated || original_has_more;
        let next_target_cursor = if has_more_targets {
            kept.last().map(|t| t.target_key.clone())
        } else {
            None
        };
        BridgeResponseFrame {
            version: 1,
            kind: BridgeResponseKind::BridgeResponse,
            request_id: request_id.to_owned(),
            result: BridgeResult::JobTargetsPage {
                node_id: node_id.clone(),
                command_id: command_id.clone(),
                targets: kept,
                has_more_targets,
                next_target_cursor,
            },
        }
    };

    if targets.is_empty() {
        let empty = build(0);
        if serde_json::to_vec(&empty)
            .map_err(|_| Error::InvalidRequest)?
            .len()
            > budget
        {
            return Err(Error::ResourceExhausted);
        }
        empty.validate()?;
        return Ok(empty);
    }

    let mut lo = 0usize;
    let mut hi = max_count;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        let candidate = build(mid);
        let fits = serde_json::to_vec(&candidate).is_ok_and(|bytes| bytes.len() <= budget);
        if fits {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    if lo == 0 {
        return Err(Error::ResourceExhausted);
    }
    let fitted = build(lo);
    fitted.validate()?;
    Ok(fitted)
}

impl BridgeStateSnapshot {
    pub fn validate(&self) -> Result<(), Error> {
        if self.nodes.len() > MAX_BRIDGE_NODES || self.jobs.len() > MAX_BRIDGE_JOBS {
            return Err(Error::ResourceExhausted);
        }
        let mut node_ids = HashSet::new();
        for node in &self.nodes {
            validate_id(&node.node_id)?;
            if !node_ids.insert(node.node_id.as_str()) {
                return Err(Error::InvalidRequest);
            }
            text(&node.label, 256).map_err(|_| Error::InvalidRequest)?;
            if let Some(ws) = &node.scheduled_workspace_id {
                validate_id(ws)?;
            }
            if node.plugins.len() > MAX_BRIDGE_PLUGINS
                || node.ready_accounts.len() > MAX_BRIDGE_ACCOUNTS
                || node.route_modes.len() > 32
            {
                return Err(Error::ResourceExhausted);
            }
            for plugin in &node.plugins {
                validate_provider(&plugin.plugin_id)?;
                if let Some(reason) = &plugin.route_unavailable_reason {
                    text(reason, 256).map_err(|_| Error::InvalidRequest)?;
                }
            }
            for account in &node.ready_accounts {
                validate_id(&account.account_id)?;
                validate_provider(&account.provider)?;
                text(&account.label, 256).map_err(|_| Error::InvalidRequest)?;
                text(&account.remote_id, 256).map_err(|_| Error::InvalidRequest)?;
                if let Some(phase) = &account.credential_phase {
                    text(phase, 64).map_err(|_| Error::InvalidRequest)?;
                }
            }
        }
        self.preferences.validate()?;
        for job in &self.jobs {
            validate_bridge_job(job)?;
        }
        Ok(())
    }

    pub fn frame(
        &self,
        browser_id: &str,
        host_instance_id: &str,
        sequence: u64,
        now: u64,
    ) -> Result<BridgeStateFrame, Error> {
        let frame = BridgeStateFrame {
            version: 1,
            kind: BridgeStateKind::BridgeState,
            browser_id: browser_id.to_owned(),
            host_instance_id: host_instance_id.to_owned(),
            sequence,
            issued_at_ms: now,
            expires_at_ms: now
                .checked_add(BRIDGE_STATE_FRESHNESS_MS)
                .ok_or(Error::Expired)?,
            state: self.clone(),
        };
        frame.validate(browser_id, now)?;
        Ok(frame)
    }
}

impl BridgeStateFrame {
    pub fn validate(&self, browser_id: &str, now: u64) -> Result<(), Error> {
        wire::uuid(&self.browser_id)?;
        wire::uuid(&self.host_instance_id)?;
        if self.version != 1
            || self.browser_id != browser_id
            || self.sequence == 0
            || self.sequence > wire::JS_MAX
            || self.issued_at_ms > now
            || self.expires_at_ms <= now
            || self.expires_at_ms > wire::JS_MAX
            || self.expires_at_ms.checked_sub(self.issued_at_ms) != Some(BRIDGE_STATE_FRESHNESS_MS)
        {
            return Err(Error::InvalidRequest);
        }
        self.state.validate()?;
        if serde_json::to_vec(self)
            .map_err(|_| Error::InvalidRequest)?
            .len()
            > MAX_CONTROL_BYTES
        {
            return Err(Error::ResourceExhausted);
        }
        Ok(())
    }
}

impl BridgeTargetPreferences {
    pub fn validate(&self) -> Result<(), Error> {
        if let Some(id) = &self.capture_target_node_id {
            validate_id(id)?;
        }
        if let Some(id) = &self.subscription_target_node_id {
            validate_id(id)?;
        }
        Ok(())
    }
}

impl BridgeRequestFrame {
    pub fn validate(&self, now: u64) -> Result<(), Error> {
        if self.version != 1 {
            return Err(Error::InvalidRequest);
        }
        wire::uuid(&self.request_id)?;
        let limit = match &self.action {
            BridgeAction::SubmitCapture { .. } | BridgeAction::CaptureStep { .. } => {
                MAX_FRAME_BYTES
            }
            _ => MAX_CONTROL_BYTES,
        };
        if serde_json::to_vec(self)
            .map_err(|_| Error::InvalidRequest)?
            .len()
            > limit
        {
            return Err(Error::ResourceExhausted);
        }
        match &self.action {
            BridgeAction::GetBridgeState
            | BridgeAction::SetCaptureMetrics { .. }
            | BridgeAction::DrainCaptureMetrics {} => Ok(()),
            BridgeAction::CaptureStep { input } => {
                input.as_ref().map(|_| ()).ok_or(Error::InvalidRequest)
            }
            BridgeAction::CompareReceipts { previous, incoming } => {
                previous.validate()?;
                incoming.validate()
            }
            BridgeAction::SetTargetPreferences {
                capture_target_node_id,
                subscription_target_node_id,
            } => {
                if let Some(id) = capture_target_node_id {
                    validate_id(id)?;
                }
                if let Some(id) = subscription_target_node_id {
                    validate_id(id)?;
                }
                Ok(())
            }
            BridgeAction::GetJob {
                node_id,
                command_id,
            } => {
                validate_id(node_id)?;
                wire::uuid(command_id)
            }
            BridgeAction::LoadJobTargets {
                node_id,
                command_id,
                cursor,
                limit,
            } => {
                validate_id(node_id)?;
                validate_id(command_id)?;
                if let Some(cursor) = cursor {
                    validate_target_key(cursor)?;
                }
                if let Some(limit) = limit
                    && (*limit == 0 || *limit > MAX_BRIDGE_JOB_TARGETS as u32)
                {
                    return Err(Error::InvalidRequest);
                }
                Ok(())
            }
            BridgeAction::SubmitCapture {
                target_node_id,
                route_mode,
                capture,
                command_ids,
            } => {
                validate_id(target_node_id)?;
                let mut ids = HashSet::new();
                if command_ids.is_empty() || command_ids.len() > trove_browser_contract::MAX_MEDIA {
                    return Err(Error::InvalidRequest);
                }
                for id in command_ids {
                    wire::uuid(id)?;
                    if id.as_bytes().get(14) != Some(&b'7') || !ids.insert(id) {
                        return Err(Error::InvalidRequest);
                    }
                }
                if let Some(mode) = route_mode {
                    text(mode, 128).map_err(|_| Error::InvalidRequest)?;
                }
                capture.validate(now).map_err(|_| Error::InvalidRequest)
            }
            BridgeAction::CheckImports {
                target_node_id,
                provider,
                probes,
            } => {
                validate_id(target_node_id)?;
                validate_provider(
                    provider
                        .strip_prefix("trove.")
                        .ok_or(Error::InvalidRequest)?,
                )?;
                if probes.is_empty()
                    || probes.len() > 32
                    || probes.iter().map(|p| p.media_ids.len()).sum::<usize>()
                        > MAX_BRIDGE_DEDUP_IDS
                {
                    return Err(Error::ResourceExhausted);
                }
                for probe in probes {
                    if probe.work_id.is_none() && probe.source_url.is_none() {
                        return Err(Error::InvalidRequest);
                    }
                    for key in probe.work_id.iter().chain(&probe.media_ids) {
                        text(key, 512).map_err(|_| Error::InvalidRequest)?;
                        if key.contains(['/', '?', '#', '=']) {
                            return Err(Error::InvalidRequest);
                        }
                    }
                    if let Some(url) = &probe.source_url {
                        let parsed = http_url(url).map_err(|_| Error::InvalidRequest)?;
                        if url.len() > 2048
                            || parsed.scheme() != "https"
                            || parsed.query().is_some()
                            || parsed.as_str() != url
                            || parsed.path() == "/"
                            || parsed.port().is_some()
                        {
                            return Err(Error::InvalidRequest);
                        }
                    }
                }
                Ok(())
            }
            BridgeAction::CheckCatalogDedup {
                target_node_id,
                provider,
                work_external_ids,
                media_external_ids,
            } => {
                validate_id(target_node_id)?;
                validate_provider(provider)?;
                if work_external_ids.len() > MAX_BRIDGE_DEDUP_IDS
                    || media_external_ids.len() > MAX_BRIDGE_DEDUP_IDS
                {
                    return Err(Error::ResourceExhausted);
                }
                for id in work_external_ids.iter().chain(media_external_ids) {
                    text(id, 512).map_err(|_| Error::InvalidRequest)?;
                }
                Ok(())
            }
            BridgeAction::JobAction {
                node_id,
                command_id,
                ..
            } => {
                validate_id(node_id)?;
                validate_id(command_id)
            }
            BridgeAction::LocateLocalItem { path } => validate_local_date_type_path(path),
            BridgeAction::QuerySubscription {
                target_node_id,
                provider,
                canonical_creator_id,
            } => {
                if let Some(id) = target_node_id {
                    validate_id(id)?;
                }
                validate_provider(provider)?;
                text(canonical_creator_id, 512).map_err(|_| Error::InvalidRequest)
            }
            BridgeAction::CreateSubscription {
                target_node_id,
                provider,
                canonical_creator_id,
                display_name,
                account_id,
                initial_window,
                include_tags,
                video_quality,
                ..
            } => {
                validate_id(target_node_id)?;
                validate_provider(provider)?;
                text(canonical_creator_id, 512).map_err(|_| Error::InvalidRequest)?;
                if let Some(name) = display_name {
                    text(name, 256).map_err(|_| Error::InvalidRequest)?;
                }
                if let Some(account) = account_id {
                    validate_id(account)?;
                }
                validate_initial_window(initial_window)?;
                validate_video_quality(video_quality.as_deref())?;
                validate_tags(include_tags)
            }
            BridgeAction::UpdateSubscription {
                target_node_id,
                provider,
                subscription_id,
                expected_revision,
                include_tags,
                video_quality,
                ..
            } => {
                validate_id(target_node_id)?;
                if let Some(p) = provider {
                    validate_provider(p)?;
                }
                validate_id(subscription_id)?;
                validate_positive_revision(expected_revision)?;
                validate_video_quality(video_quality.as_deref())?;
                validate_tags(include_tags)
            }
            BridgeAction::ExternalOperation {
                target_node_id,
                provider,
                operation,
            } => {
                validate_id(target_node_id)?;
                validate_provider(provider)?;
                validate_external_operation_action(operation)
            }
        }
    }
}

/// Validates a local filesystem path intended for Finder `date-type` reveal.
/// Rejects relative paths, parent traversal (`..`), and control characters.
pub fn validate_local_date_type_path(value: &str) -> Result<(), Error> {
    text(value, 4096).map_err(|_| Error::InvalidRequest)?;
    let path = Path::new(value);
    if !path.is_absolute() {
        return Err(Error::InvalidRequest);
    }
    for component in path.components() {
        if matches!(component, Component::ParentDir) {
            return Err(Error::InvalidRequest);
        }
    }
    Ok(())
}

/// Reveal a validated local `date-type` item in macOS Finder (`open -R`).
pub fn reveal_in_finder(path: &str) -> Result<(), BridgeErrorCode> {
    validate_local_date_type_path(path).map_err(|_| BridgeErrorCode::InvalidRequest)?;
    let target = Path::new(path);
    if !target.exists() {
        return Err(BridgeErrorCode::NotFound);
    }
    #[cfg(target_os = "macos")]
    {
        let status = std::process::Command::new("/usr/bin/open")
            .arg("-R")
            .arg(target)
            .status()
            .map_err(|_| BridgeErrorCode::Failed)?;
        if status.success() {
            Ok(())
        } else {
            Err(BridgeErrorCode::Failed)
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = target;
        Ok(())
    }
}

/// Bounded 0600 file store for independent capture & subscription target preferences.
#[derive(Clone)]
pub struct BridgePreferencesStore {
    path: PathBuf,
}

impl BridgePreferencesStore {
    pub fn in_directory(directory: &Path) -> Self {
        Self {
            path: directory.join("bridge-preferences.json"),
        }
    }

    pub fn load(&self) -> BridgeTargetPreferences {
        let Ok(bytes) = std::fs::read(&self.path) else {
            return BridgeTargetPreferences::default();
        };
        if bytes.len() > MAX_CONTROL_BYTES {
            return BridgeTargetPreferences::default();
        }
        serde_json::from_slice::<BridgeTargetPreferences>(&bytes)
            .ok()
            .filter(|prefs| prefs.validate().is_ok())
            .unwrap_or_default()
    }

    pub fn save(&self, preferences: &BridgeTargetPreferences) -> Result<(), Error> {
        preferences.validate()?;
        let bytes = serde_json::to_vec(preferences).map_err(|_| Error::InvalidRequest)?;
        if bytes.len() > MAX_CONTROL_BYTES {
            return Err(Error::ResourceExhausted);
        }
        let temp = self
            .path
            .with_extension(format!("tmp-{}", uuid::Uuid::now_v7()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_CLOEXEC)
            .open(&temp)
            .map_err(|_| Error::CaptureFailed)?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(|_| Error::CaptureFailed)?;
        drop(file);
        std::fs::set_permissions(&temp, std::fs::Permissions::from_mode(0o600))
            .map_err(|_| Error::CaptureFailed)?;
        std::fs::rename(&temp, &self.path).map_err(|_| {
            let _ = std::fs::remove_file(&temp);
            Error::CaptureFailed
        })
    }
}

/// Optional static node configuration (`nodes.json`) loaded from the native directory
/// when no live Trove host controller has published a newer state snapshot yet.
pub fn load_configured_nodes(directory: &Path) -> Vec<BridgeNode> {
    let path = std::env::var_os("TROVE_BROWSER_NODES_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| directory.join("nodes.json"));
    let Ok(bytes) = std::fs::read(path) else {
        return Vec::new();
    };
    if bytes.len() > MAX_CONTROL_BYTES {
        return Vec::new();
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct NodesFile {
        #[serde(default)]
        nodes: Vec<BridgeNode>,
    }
    let Ok(parsed) = serde_json::from_slice::<NodesFile>(&bytes) else {
        return Vec::new();
    };
    let snapshot = BridgeStateSnapshot {
        nodes: parsed.nodes,
        ..Default::default()
    };
    if snapshot.validate().is_ok() {
        snapshot.nodes
    } else {
        Vec::new()
    }
}

fn validate_id(value: &str) -> Result<(), Error> {
    text(value, 128).map_err(|_| Error::InvalidRequest)?;
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
    {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

fn validate_provider(value: &str) -> Result<(), Error> {
    text(value, 128).map_err(|_| Error::InvalidRequest)?;
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

fn validate_initial_window(value: &InitialWindow) -> Result<(), Error> {
    match value {
        InitialWindow::CurrentMonth
        | InitialWindow::CurrentYear
        | InitialWindow::All
        | InitialWindow::HeadOnly => Ok(()),
        InitialWindow::Since(ts) => {
            text(ts, 64).map_err(|_| Error::InvalidRequest)?;
            if ts.chars().any(char::is_whitespace) || !ts.contains('T') {
                return Err(Error::InvalidRequest);
            }
            Ok(())
        }
    }
}

fn validate_video_quality(value: Option<&str>) -> Result<(), Error> {
    match value {
        None | Some("all" | "best") => Ok(()),
        Some(_) => Err(Error::InvalidRequest),
    }
}

fn validate_positive_revision(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 20
        || (value.len() > 1 && value.starts_with('0'))
        || !value.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Error::InvalidRequest);
    }
    let parsed: u64 = value.parse().map_err(|_| Error::InvalidRequest)?;
    if parsed == 0 || parsed > i64::MAX as u64 {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

fn validate_tags(tags: &[String]) -> Result<(), Error> {
    if tags.len() > MAX_SUBSCRIPTION_TAGS {
        return Err(Error::ResourceExhausted);
    }
    let mut seen = HashSet::new();
    for tag in tags {
        text(tag, 128).map_err(|_| Error::InvalidRequest)?;
        if tag.trim() != tag || !seen.insert(tag.as_str()) {
            return Err(Error::InvalidRequest);
        }
    }
    Ok(())
}

fn validate_positive_u64_revision(value: u64) -> Result<(), Error> {
    if value == 0 || value > i64::MAX as u64 {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

fn validate_optional_uuid(value: Option<&str>) -> Result<(), Error> {
    if let Some(id) = value {
        wire::uuid(id)?;
    }
    Ok(())
}

fn validate_optional_route_mode(value: Option<&str>) -> Result<(), Error> {
    if let Some(mode) = value {
        text(mode, 128).map_err(|_| Error::InvalidRequest)?;
    }
    Ok(())
}

fn validate_hex_digest(value: &str) -> Result<(), Error> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

fn validate_optional_json(raw: Option<&str>) -> Result<(), Error> {
    if let Some(value) = raw {
        if value.len() > MAX_EXTERNAL_INPUT_BYTES {
            return Err(Error::ResourceExhausted);
        }
        if serde_json::from_str::<serde_json::Value>(value).is_err() {
            return Err(Error::InvalidRequest);
        }
    }
    Ok(())
}

fn validate_external_operation_action(action: &ExternalOperationAction) -> Result<(), Error> {
    match action {
        ExternalOperationAction::Select {
            command_id,
            operation_id,
            account_id,
            route_mode,
            target,
            action_kind,
            selection_json,
            input_json,
            origin_provider,
            origin_account_id,
            origin_source_target,
            source_label,
            work_external_id,
            source_format_name,
            source_format_version,
            selection_format_name,
            selection_format_version,
            selected_ref_format_name,
            selected_ref_format_version,
            selected_key,
        } => {
            validate_optional_uuid(command_id.as_deref())?;
            validate_optional_uuid(operation_id.as_deref())?;
            if let Some(account) = account_id {
                validate_id(account)?;
            }
            validate_optional_route_mode(route_mode.as_deref())?;
            text(target, 4096).map_err(|_| Error::InvalidRequest)?;
            validate_id(action_kind)?;
            validate_optional_json(selection_json.as_deref())?;
            validate_optional_json(input_json.as_deref())?;
            if let Some(origin_prov) = origin_provider {
                validate_provider(origin_prov)?;
            }
            if let Some(origin_acc) = origin_account_id {
                validate_id(origin_acc)?;
            }
            if let Some(origin_src) = origin_source_target {
                text(origin_src, 4096).map_err(|_| Error::InvalidRequest)?;
            }
            if let Some(label) = source_label {
                text(label, 256).map_err(|_| Error::InvalidRequest)?;
            }
            if let Some(work_id) = work_external_id {
                text(work_id, 512).map_err(|_| Error::InvalidRequest)?;
            }
            if let Some(key) = selected_key {
                text(key, 4096).map_err(|_| Error::InvalidRequest)?;
            }
            for (name, version) in [
                (source_format_name, source_format_version),
                (selection_format_name, selection_format_version),
                (selected_ref_format_name, selected_ref_format_version),
            ] {
                text(name, 128).map_err(|_| Error::InvalidRequest)?;
                if *version != 1 {
                    return Err(Error::InvalidRequest);
                }
            }
            Ok(())
        }
        ExternalOperationAction::Quote {
            command_id,
            operation_id,
            expected_revision,
            route_mode,
        }
        | ExternalOperationAction::Inspect {
            command_id,
            operation_id,
            expected_revision,
            route_mode,
        } => {
            validate_optional_uuid(command_id.as_deref())?;
            wire::uuid(operation_id)?;
            validate_positive_u64_revision(*expected_revision)?;
            validate_optional_route_mode(route_mode.as_deref())
        }
        ExternalOperationAction::Confirm {
            command_id,
            operation_id,
            expected_revision,
            accept_exact_request,
        } => {
            validate_optional_uuid(command_id.as_deref())?;
            wire::uuid(operation_id)?;
            validate_positive_u64_revision(*expected_revision)?;
            if !*accept_exact_request {
                return Err(Error::InvalidRequest);
            }
            Ok(())
        }
        ExternalOperationAction::Dispatch {
            command_id,
            operation_id,
            expected_revision,
            confirmation_id,
            route_mode,
        } => {
            validate_optional_uuid(command_id.as_deref())?;
            wire::uuid(operation_id)?;
            validate_positive_u64_revision(*expected_revision)?;
            wire::uuid(confirmation_id)?;
            validate_optional_route_mode(route_mode.as_deref())
        }
        ExternalOperationAction::Get { operation_id } => wire::uuid(operation_id),
        ExternalOperationAction::List {
            target,
            origin_provider,
            origin_source_target,
            limit,
        } => {
            match (origin_provider, origin_source_target) {
                (Some(provider), Some(key)) if target.is_some() => {
                    text(provider, 128).map_err(|_| Error::InvalidRequest)?;
                    text(key, 4096).map_err(|_| Error::InvalidRequest)?;
                }
                (None, None) => {}
                _ => return Err(Error::InvalidRequest),
            }
            if let Some(t) = target {
                text(t, 4096).map_err(|_| Error::InvalidRequest)?;
            }
            if let Some(lim) = limit
                && (*lim == 0 || *lim > 128)
            {
                return Err(Error::InvalidRequest);
            }
            Ok(())
        }
        ExternalOperationAction::Cancel {
            command_id,
            operation_id,
            expected_revision,
        } => {
            validate_optional_uuid(command_id.as_deref())?;
            wire::uuid(operation_id)?;
            validate_positive_u64_revision(*expected_revision)
        }
        ExternalOperationAction::Publish {
            command_id,
            operation_id,
            expected_revision,
            ready_digest,
            name,
            route_mode,
        } => {
            validate_optional_uuid(command_id.as_deref())?;
            wire::uuid(operation_id)?;
            validate_positive_u64_revision(*expected_revision)?;
            if let Some(digest) = ready_digest {
                validate_hex_digest(digest)?;
            }
            if let Some(item_name) = name {
                text(item_name, 256).map_err(|_| Error::InvalidRequest)?;
            }
            validate_optional_route_mode(route_mode.as_deref())
        }
    }
}

fn validate_percent_f64(value: Option<f64>) -> Result<(), Error> {
    if let Some(pct) = value
        && (!pct.is_finite() || !(0.0..=100.0).contains(&pct))
    {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

fn validate_rate_f64(value: Option<f64>) -> Result<(), Error> {
    if let Some(rate) = value
        && (!rate.is_finite() || rate < 0.0)
    {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

fn validate_bridge_watermark(wm: &BridgeObservationWatermark) -> Result<(), Error> {
    if wm.attempt > wire::JS_MAX
        || wm.generation > wire::JS_MAX
        || wm.sequence > wire::JS_MAX
        || wm.stage_instance > wire::JS_MAX
    {
        return Err(Error::InvalidRequest);
    }
    if !wm.observation_id.is_empty() {
        text(&wm.observation_id, 128).map_err(|_| Error::InvalidRequest)?;
    }
    Ok(())
}

fn validate_bridge_stage_meter(meter: &BridgeStageMeter) -> Result<(), Error> {
    text(&meter.phase, 64).map_err(|_| Error::InvalidRequest)?;
    text(&meter.unit, 64).map_err(|_| Error::InvalidRequest)?;
    if meter.stage_instance > wire::JS_MAX || meter.eta_seconds.is_some_and(|v| v > wire::JS_MAX) {
        return Err(Error::InvalidRequest);
    }
    validate_percent_f64(meter.percent)?;
    validate_rate_f64(meter.rate_per_sec)?;
    if !meter.eta_basis.is_empty() {
        text(&meter.eta_basis, 128).map_err(|_| Error::InvalidRequest)?;
    }
    if let Some(reason) = &meter.waiting_reason {
        text(reason, 64).map_err(|_| Error::InvalidRequest)?;
    }
    Ok(())
}

fn validate_bridge_progress(progress: &BridgeProgress) -> Result<(), Error> {
    if progress.display_percent.is_some_and(|p| p > 100)
        || progress.eta_seconds.is_some_and(|v| v > wire::JS_MAX)
        || progress.generation.is_some_and(|v| v > wire::JS_MAX)
        || progress.stage_instance.is_some_and(|v| v > wire::JS_MAX)
        || progress.last_sample_at_ms.is_some_and(|v| v > wire::JS_MAX)
    {
        return Err(Error::InvalidRequest);
    }
    validate_percent_f64(progress.exact_percent)?;
    validate_rate_f64(progress.rate_per_sec)?;
    if let Some(obs_id) = &progress.observation_id
        && !obs_id.is_empty()
    {
        text(obs_id, 128).map_err(|_| Error::InvalidRequest)?;
    }
    if let Some(wm) = &progress.watermark {
        validate_bridge_watermark(wm)?;
    }
    if let Some(basis) = &progress.eta_basis
        && !basis.is_empty()
    {
        text(basis, 128).map_err(|_| Error::InvalidRequest)?;
    }
    if let Some(reason) = &progress.waiting_reason {
        text(reason, 64).map_err(|_| Error::InvalidRequest)?;
    }
    if progress.stage_meters.len() > MAX_BRIDGE_STAGE_METERS {
        return Err(Error::ResourceExhausted);
    }
    for meter in &progress.stage_meters {
        validate_bridge_stage_meter(meter)?;
    }
    Ok(())
}

fn validate_bridge_target(target: &BridgeJobTarget) -> Result<(), Error> {
    text(&target.target_key, 512).map_err(|_| Error::InvalidRequest)?;
    text(&target.name, 512).map_err(|_| Error::InvalidRequest)?;
    text(&target.media_kind, 64).map_err(|_| Error::InvalidRequest)?;
    text(&target.phase, 64).map_err(|_| Error::InvalidRequest)?;
    text(&target.unit, 64).map_err(|_| Error::InvalidRequest)?;
    if target.stage_instance > wire::JS_MAX || target.eta_seconds.is_some_and(|v| v > wire::JS_MAX)
    {
        return Err(Error::InvalidRequest);
    }
    validate_percent_f64(target.percent)?;
    validate_rate_f64(target.rate_per_sec)?;
    if let Some(basis) = &target.eta_basis
        && !basis.is_empty()
    {
        text(basis, 128).map_err(|_| Error::InvalidRequest)?;
    }
    if let Some(reason) = &target.waiting_reason {
        text(reason, 64).map_err(|_| Error::InvalidRequest)?;
    }
    if let Some(label) = &target.failure_label {
        text(label, 256).map_err(|_| Error::InvalidRequest)?;
    }
    if let Some(wm) = &target.watermark {
        validate_bridge_watermark(wm)?;
    }
    if target.stage_meters.len() > MAX_BRIDGE_STAGE_METERS {
        return Err(Error::ResourceExhausted);
    }
    for meter in &target.stage_meters {
        validate_bridge_stage_meter(meter)?;
    }
    Ok(())
}

fn validate_job_targets_page(
    node_id: &str,
    command_id: &str,
    targets: &[BridgeJobTarget],
    has_more_targets: bool,
    next_target_cursor: Option<&str>,
) -> Result<(), Error> {
    validate_id(node_id)?;
    validate_id(command_id)?;
    if targets.len() > MAX_BRIDGE_JOB_TARGETS {
        return Err(Error::ResourceExhausted);
    }
    let mut prev_key: Option<&str> = None;
    for target in targets {
        validate_target_key(&target.target_key)?;
        if let Some(prev) = prev_key
            && target.target_key.as_str() <= prev
        {
            return Err(Error::InvalidRequest);
        }
        prev_key = Some(target.target_key.as_str());
        validate_bridge_target(target)?;
    }
    if has_more_targets {
        let last_key = targets
            .last()
            .map(|t| t.target_key.as_str())
            .ok_or(Error::InvalidRequest)?;
        let cursor = next_target_cursor.ok_or(Error::InvalidRequest)?;
        validate_target_key(cursor)?;
        if cursor != last_key {
            return Err(Error::InvalidRequest);
        }
    } else if next_target_cursor.is_some() {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

fn validate_bridge_job(job: &BridgeJobStatus) -> Result<(), Error> {
    validate_id(&job.command_id)?;
    validate_id(&job.node_id)?;
    validate_provider(&job.provider)?;
    text(&job.title, 512).map_err(|_| Error::InvalidRequest)?;
    if let Some(origin) = &job.origin
        && !matches!(origin.as_str(), "capture" | "subscription" | "source")
    {
        return Err(Error::InvalidRequest);
    }
    text(&job.phase, 128).map_err(|_| Error::InvalidRequest)?;
    if job.percent.is_some_and(|p| p > 100)
        || job.updated_at_ms > wire::JS_MAX
        || job.eta_seconds.is_some_and(|v| v > wire::JS_MAX)
    {
        return Err(Error::InvalidRequest);
    }
    if let Some(path) = &job.local_date_type_path {
        validate_local_date_type_path(path)?;
    }
    if let Some(cursor) = &job.next_target_cursor {
        text(cursor, 512).map_err(|_| Error::InvalidRequest)?;
    }
    validate_bridge_progress(&job.progress)?;
    if job.targets.len() > MAX_BRIDGE_JOB_TARGETS {
        return Err(Error::ResourceExhausted);
    }
    let mut target_keys = HashSet::with_capacity(job.targets.len());
    for target in &job.targets {
        if !target_keys.insert(target.target_key.as_str()) {
            return Err(Error::InvalidRequest);
        }
        validate_bridge_target(target)?;
    }
    Ok(())
}
