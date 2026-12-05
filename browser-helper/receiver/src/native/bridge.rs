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
use trove_browser_contract::{Capture, text};

use super::{Error, MAX_CONTROL_BYTES, MAX_FRAME_BYTES, wire};

pub const MAX_BRIDGE_NODES: usize = 32;
pub const MAX_BRIDGE_PLUGINS: usize = 64;
pub const MAX_BRIDGE_ACCOUNTS: usize = 64;
pub const MAX_BRIDGE_JOBS: usize = 64;
pub const MAX_BRIDGE_DEDUP_IDS: usize = 128;
pub const MAX_SUBSCRIPTION_TAGS: usize = 64;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeJobState {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
    Paused,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeJobStatus {
    pub command_id: String,
    pub node_id: String,
    pub provider: String,
    pub title: String,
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
    /// Optional local `date-type` filesystem path for completed local items.
    #[serde(default)]
    pub local_date_type_path: Option<String>,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeErrorCode {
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
    Failed,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BridgeAction {
    GetBridgeState,
    SetTargetPreferences {
        #[serde(default)]
        capture_target_node_id: Option<String>,
        #[serde(default)]
        subscription_target_node_id: Option<String>,
    },
    SubmitCapture {
        target_node_id: String,
        #[serde(default)]
        route_mode: Option<String>,
        capture: Box<Capture>,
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum BridgeResult {
    BridgeState {
        state: BridgeStateSnapshot,
    },
    Preferences {
        preferences: BridgeTargetPreferences,
    },
    CaptureSubmitted {
        target_node_id: String,
        command_id: String,
        capture_id: String,
    },
    CatalogDedup {
        dedup: CatalogDedupResult,
    },
    JobUpdated {
        job: BridgeJobStatus,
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
    Error {
        code: BridgeErrorCode,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        block_reason: Option<SubscriptionBlockReason>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
            validate_id(&job.command_id)?;
            validate_id(&job.node_id)?;
            validate_provider(&job.provider)?;
            text(&job.title, 512).map_err(|_| Error::InvalidRequest)?;
            text(&job.phase, 128).map_err(|_| Error::InvalidRequest)?;
            if job.percent.is_some_and(|p| p > 100) || job.updated_at_ms > wire::JS_MAX {
                return Err(Error::InvalidRequest);
            }
            if let Some(path) = &job.local_date_type_path {
                validate_local_date_type_path(path)?;
            }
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
            BridgeAction::SubmitCapture { .. } => MAX_FRAME_BYTES,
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
            BridgeAction::GetBridgeState => Ok(()),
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
            BridgeAction::SubmitCapture {
                target_node_id,
                route_mode,
                capture,
            } => {
                validate_id(target_node_id)?;
                if let Some(mode) = route_mode {
                    text(mode, 128).map_err(|_| Error::InvalidRequest)?;
                }
                capture.validate(now).map_err(|_| Error::InvalidRequest)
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
