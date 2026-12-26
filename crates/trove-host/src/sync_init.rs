//! Standalone vector-version initial synchronization for a Trove library replica.
//!
//! Convergence is decided strictly by writer version-vector prefix coverage
//! (`applied_version`) and `pending == 0`, with remote database epoch continuity
//! and writer-ID collision checks enforced BEFORE enabling replication on any
//! connection (including reconnects), after post-sync verification, and again on
//! the drained local database state. Scalar `head`/`change_head` equality is
//! never treated as proof of convergence.
use crate::{
    Error, Result, TroveHost,
    progress::{FailureCursor, ProgressCursor, ProgressEmitter, ProgressUpdate},
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use trove_core::library::{Library, catalog::WORK_BODY_TYPE};
use weft_core::{
    ConnectError, ErrorCode,
    client::Client,
    items::{
        DIRECTORY_TYPE, GetItem, GetItemManifest, ItemBodyAvailability, ItemBodyKey, ItemBodyState,
        ItemBodySyncReadiness, ItemContentKind, ItemFilter, ItemManifest, ItemPeerVersion,
        ItemQuery, ItemQueryScope, ItemSpaceKey, ItemSpaceState, ItemVersion, MAX_ITEM_BODY_HEADS,
        MAX_SPACE_PEERS, PageItems, QueryItems, ReadItemBodyStates,
    },
    peer::{RouteConfig, RouteError, RouteLease, RoutePhase, RouteSession},
    proto::weft::peers::v1::PeerIdentity,
    service::Owner,
};
use weft_storage::pairings::{PairingRecord, PairingRoute};

/// Typed, redacted failures for standalone initial synchronization.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SyncError {
    #[error("invalid sync-init input: {0}")]
    InvalidInput(&'static str),
    #[error("invalid frozen target applied version")]
    InvalidTargetVersion,
    #[error("invalid organization space state")]
    InvalidSpaceState,
    #[error("sync-init requires isolation from other enabled peer pairings")]
    PeerIsolationViolation,
    #[error("writer identity collision detected for peer_id {peer_id}")]
    WriterIdCollision { peer_id: u64 },
    #[error(
        "remote database epoch changed across sync (expected {expected}, observed {observed}, route generation {route_generation})"
    )]
    RemoteEpochChanged {
        expected: String,
        observed: String,
        route_generation: u64,
    },
    #[error(
        "remote replica peer identity changed inside the same epoch (expected {expected_peer_id}, observed {observed_peer_id}, route generation {route_generation})"
    )]
    RemoteIdentityChanged {
        expected_peer_id: u64,
        observed_peer_id: u64,
        route_generation: u64,
    },
    #[error("local database epoch or peer identity changed during sync")]
    LocalEpochChanged,
    #[error("remote organization journal regressed during sync")]
    RemoteJournalRegressed,
    #[error("local organization journal regressed during sync")]
    LocalJournalRegressed,
    #[error("candidate peer route failed: {0}")]
    Route(#[from] RouteError),
    #[error("candidate peer route stopped before sync convergence ({error:?})")]
    RouteFailed { error: Option<RouteError> },
    #[error(
        "sync deadline exceeded during {phase} (missing_operations={missing_operations}, local_pending={local_pending}, pending_work_bodies={pending_work_bodies})"
    )]
    DeadlineExceeded {
        phase: &'static str,
        missing_operations: u64,
        local_pending: u32,
        pending_work_bodies: usize,
    },
    #[error("post-sync verification failed: {0}")]
    VerificationFailed(&'static str),
    #[error(
        "drained local state is not converged (local_pending={local_pending}, missing_operations={missing_operations})"
    )]
    PostDrainNotConverged {
        local_pending: u32,
        missing_operations: u64,
    },
    #[error("initial sync was cancelled")]
    Cancelled,
}

/// Optional frozen target captured from the candidate peer before starting initial sync.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenTarget {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<String>,
    pub applied_version: ItemVersion,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TargetFileWire {
    #[serde(default)]
    key: Option<ItemSpaceKey>,
    #[serde(default)]
    epoch: Option<String>,
    #[serde(default)]
    peer_id: Option<u64>,
    #[serde(default)]
    head: Option<u64>,
    #[serde(default)]
    change_head: Option<u64>,
    applied_version: ItemVersion,
    #[serde(default)]
    pending: Option<u32>,
    #[serde(default)]
    item_count: Option<u64>,
    #[serde(default)]
    edge_count: Option<u64>,
}

/// Parse and validate a frozen target version JSON document.
///
/// Accepts either a minimal `{ "epoch": "...", "applied_version": [...] }` payload
/// or a full serialized `ItemSpaceState` snapshot exported from the candidate peer.
pub fn parse_target_json(
    bytes: &[u8],
    expected_space: &ItemSpaceKey,
) -> std::result::Result<FrozenTarget, SyncError> {
    let wire: TargetFileWire =
        serde_json::from_slice(bytes).map_err(|_| SyncError::InvalidTargetVersion)?;
    if let Some(key) = &wire.key
        && key != expected_space
    {
        return Err(SyncError::InvalidTargetVersion);
    }
    if let Some(epoch) = &wire.epoch
        && uuid::Uuid::parse_str(epoch).is_err()
    {
        return Err(SyncError::InvalidTargetVersion);
    }
    if wire.pending.is_some_and(|pending| pending > 0) {
        return Err(SyncError::InvalidTargetVersion);
    }
    if let (Some(head), Some(change_head)) = (wire.head, wire.change_head)
        && change_head > head
    {
        return Err(SyncError::InvalidTargetVersion);
    }
    let _ = (wire.peer_id, wire.item_count, wire.edge_count);
    let applied_version = canonicalize_version(wire.applied_version)?;
    Ok(FrozenTarget {
        epoch: wire.epoch,
        applied_version,
    })
}

/// Validate and canonicalize a version vector (sorted unique writers, valid positive counters).
pub fn canonicalize_version(
    mut version: ItemVersion,
) -> std::result::Result<ItemVersion, SyncError> {
    if version.len() > MAX_SPACE_PEERS
        || version
            .iter()
            .any(|entry| entry.counter == 0 || entry.counter > i32::MAX as u32)
    {
        return Err(SyncError::InvalidTargetVersion);
    }
    version.sort_by_key(|entry| entry.peer_id);
    if version
        .windows(2)
        .any(|pair| pair[0].peer_id == pair[1].peer_id)
    {
        return Err(SyncError::InvalidTargetVersion);
    }
    Ok(version)
}

/// Validate a strictly canonical version vector as returned by `weft-storage`.
pub fn validate_version(version: &[ItemPeerVersion]) -> std::result::Result<(), SyncError> {
    if version.len() > MAX_SPACE_PEERS
        || version
            .iter()
            .any(|entry| entry.counter == 0 || entry.counter > i32::MAX as u32)
        || version
            .windows(2)
            .any(|pair| pair[0].peer_id >= pair[1].peer_id)
    {
        return Err(SyncError::InvalidTargetVersion);
    }
    Ok(())
}

/// Validate an `ItemSpaceState` against the expected `ItemSpaceKey` and structural invariants.
pub fn validate_space_state(
    expected_space: &ItemSpaceKey,
    state: &ItemSpaceState,
) -> std::result::Result<(), SyncError> {
    if &state.key != expected_space
        || uuid::Uuid::parse_str(&state.epoch).is_err()
        || state.change_head > state.head
    {
        return Err(SyncError::InvalidSpaceState);
    }
    validate_version(&state.applied_version).map_err(|_| SyncError::InvalidSpaceState)
}

/// Return the contiguous applied counter for `peer_id`, or `0` if absent.
pub fn peer_prefix(version: &[ItemPeerVersion], peer_id: u64) -> u32 {
    version
        .iter()
        .find(|entry| entry.peer_id == peer_id)
        .map_or(0, |entry| entry.counter)
}

/// Return `true` iff `applied` covers every writer counter present in `target`.
pub fn version_covers(applied: &[ItemPeerVersion], target: &[ItemPeerVersion]) -> bool {
    target
        .iter()
        .all(|writer| peer_prefix(applied, writer.peer_id) >= writer.counter)
}

/// Count how many operations in `target` are not yet covered by `applied`.
pub fn missing_operations(applied: &[ItemPeerVersion], target: &[ItemPeerVersion]) -> u64 {
    target
        .iter()
        .map(|writer| {
            u64::from(
                writer
                    .counter
                    .saturating_sub(peer_prefix(applied, writer.peer_id)),
            )
        })
        .sum()
}

/// Sum all writer counters in a version vector.
pub fn version_total(version: &[ItemPeerVersion]) -> u64 {
    version.iter().map(|writer| u64::from(writer.counter)).sum()
}

/// Return `true` iff every received manifest in the space has been applied cleanly
/// (`pending == 0`, `change_head == head`, and `sum(applied_version) == head`).
pub fn fully_applied(state: &ItemSpaceState) -> bool {
    state.pending == 0
        && state.change_head == state.head
        && version_total(&state.applied_version) == state.head
}

/// Return `true` iff a selected local body has fully applied and covers the remote body version.
pub fn body_is_ready(local: &ItemBodyState, remote: &ItemBodyState) -> bool {
    local.selected
        && local.availability == ItemBodyAvailability::Ready
        && local.pending == 0
        && remote.availability == ItemBodyAvailability::Ready
        && remote.pending == 0
        && local.peer_id != remote.peer_id
        && version_covers(&local.applied_version, &remote.applied_version)
}

/// Paired local and remote states observed on a single verified route generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConvergenceObservation {
    pub local: ItemSpaceState,
    pub remote: ItemSpaceState,
    pub route_generation: u64,
}

/// Summary metrics derived from one convergence evaluation step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConvergenceProgress {
    pub route_generation: u64,
    pub local_head: u64,
    pub local_change_head: u64,
    pub local_pending: u32,
    pub remote_pending: u32,
    pub local_applied_ops: u64,
    pub target_applied_ops: u64,
    pub missing_operations: u64,
    pub covers_target: bool,
    pub local_fully_applied: bool,
    pub remote_fully_applied: bool,
    pub target_version: ItemVersion,
}

/// Result of evaluating one local/remote sync observation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConvergenceDecision {
    InProgress(ConvergenceProgress),
    /// The target vector contains this replica's own `peer_id`; callers must prove
    /// shared history via an exact manifest witness on the remote peer before
    /// accepting vector coverage.
    NeedsWriterWitness {
        peer_id: u64,
        counter: u32,
        progress: ConvergenceProgress,
    },
    Converged(ConvergenceProgress),
}

/// Deterministic state machine tracking vector-version coverage, `pending == 0`,
/// writer-ID collision checks, and remote/local database epoch continuity across reconnects.
#[derive(Clone, Debug)]
pub struct ConvergenceTracker {
    space: ItemSpaceKey,
    frozen_target: Option<FrozenTarget>,
    expected_remote_epoch: Option<String>,
    expected_remote_peer_id: Option<u64>,
    expected_local_identity: Option<(String, u64)>,
    verified_local_writer_counter: u32,
    last_local_head: u64,
    last_local_change_head: u64,
    last_remote_head: u64,
    last_remote_change_head: u64,
}

impl ConvergenceTracker {
    pub fn new(
        space: ItemSpaceKey,
        frozen_target: Option<FrozenTarget>,
    ) -> std::result::Result<Self, SyncError> {
        let expected_remote_epoch = if let Some(target) = &frozen_target {
            validate_version(&target.applied_version)?;
            if let Some(epoch) = &target.epoch
                && uuid::Uuid::parse_str(epoch).is_err()
            {
                return Err(SyncError::InvalidTargetVersion);
            }
            target.epoch.clone()
        } else {
            None
        };
        Ok(Self {
            space,
            frozen_target,
            expected_remote_epoch,
            expected_remote_peer_id: None,
            expected_local_identity: None,
            verified_local_writer_counter: 0,
            last_local_head: 0,
            last_local_change_head: 0,
            last_remote_head: 0,
            last_remote_change_head: 0,
        })
    }

    pub fn expected_remote_epoch(&self) -> Option<&str> {
        self.expected_remote_epoch.as_deref()
    }

    /// Record a verified shared manifest witness for `(peer_id, counter)` so a warm
    /// re-sync where remote already holds local's own operations can converge safely.
    pub fn record_verified_local_writer(&mut self, peer_id: u64, counter: u32) {
        if self
            .expected_local_identity
            .as_ref()
            .is_some_and(|(_, local_peer)| *local_peer == peer_id)
        {
            self.verified_local_writer_counter = self.verified_local_writer_counter.max(counter);
        }
    }

    /// Validate local and remote identities, epoch continuity, and writer-ID disjointness
    /// on a read-only preflight probe BEFORE enabling bidirectional replication.
    pub fn check_preflight(
        &mut self,
        local: &ItemSpaceState,
        remote: &ItemSpaceState,
        route_generation: u64,
    ) -> std::result::Result<(), SyncError> {
        self.check_local_continuity(local)?;
        self.check_remote_continuity(remote, route_generation)?;
        check_distinct_replicas(local, remote)
    }

    fn check_local_continuity(
        &mut self,
        local: &ItemSpaceState,
    ) -> std::result::Result<(), SyncError> {
        validate_space_state(&self.space, local)?;
        if let Some((expected_epoch, expected_peer)) = &self.expected_local_identity {
            if local.epoch != *expected_epoch || local.peer_id != *expected_peer {
                return Err(SyncError::LocalEpochChanged);
            }
        } else {
            self.expected_local_identity = Some((local.epoch.clone(), local.peer_id));
        }
        if local.head < self.last_local_head || local.change_head < self.last_local_change_head {
            return Err(SyncError::LocalJournalRegressed);
        }
        self.last_local_head = local.head;
        self.last_local_change_head = local.change_head;
        Ok(())
    }

    /// Enforce remote epoch, peer identity, and journal monotonicity across reconnects.
    pub fn check_remote_continuity(
        &mut self,
        remote: &ItemSpaceState,
        route_generation: u64,
    ) -> std::result::Result<(), SyncError> {
        validate_space_state(&self.space, remote)?;
        if let Some(expected_epoch) = &self.expected_remote_epoch {
            if remote.epoch != *expected_epoch {
                return Err(SyncError::RemoteEpochChanged {
                    expected: expected_epoch.clone(),
                    observed: remote.epoch.clone(),
                    route_generation,
                });
            }
        } else {
            self.expected_remote_epoch = Some(remote.epoch.clone());
        }
        if let Some(expected_peer) = self.expected_remote_peer_id {
            if remote.peer_id != expected_peer {
                return Err(SyncError::RemoteIdentityChanged {
                    expected_peer_id: expected_peer,
                    observed_peer_id: remote.peer_id,
                    route_generation,
                });
            }
        } else {
            self.expected_remote_peer_id = Some(remote.peer_id);
        }
        if remote.head < self.last_remote_head || remote.change_head < self.last_remote_change_head
        {
            return Err(SyncError::RemoteJournalRegressed);
        }
        self.last_remote_head = remote.head;
        self.last_remote_change_head = remote.change_head;
        Ok(())
    }

    /// Evaluate whether the local replica has safely converged to the target version vector.
    pub fn evaluate(
        &mut self,
        obs: &ConvergenceObservation,
    ) -> std::result::Result<ConvergenceDecision, SyncError> {
        self.check_local_continuity(&obs.local)?;
        self.check_remote_continuity(&obs.remote, obs.route_generation)?;
        check_distinct_replicas(&obs.local, &obs.remote)?;

        let target_version = match &self.frozen_target {
            Some(target) => target.applied_version.clone(),
            None => obs.remote.applied_version.clone(),
        };
        let covers_target = version_covers(&obs.local.applied_version, &target_version);
        let missing = missing_operations(&obs.local.applied_version, &target_version);
        let local_fully_applied = fully_applied(&obs.local);
        let remote_fully_applied = fully_applied(&obs.remote);
        let remote_ready = self.frozen_target.is_some() || remote_fully_applied;

        let progress = ConvergenceProgress {
            route_generation: obs.route_generation,
            local_head: obs.local.head,
            local_change_head: obs.local.change_head,
            local_pending: obs.local.pending,
            remote_pending: obs.remote.pending,
            local_applied_ops: version_total(&obs.local.applied_version),
            target_applied_ops: version_total(&target_version),
            missing_operations: missing,
            covers_target,
            local_fully_applied,
            remote_fully_applied,
            target_version: target_version.clone(),
        };
        if !(covers_target && local_fully_applied && remote_ready) {
            return Ok(ConvergenceDecision::InProgress(progress));
        }

        // If the target version includes this replica's own writer peer_id, require an
        // explicit shared-manifest witness on the remote peer before trusting vector coverage.
        let local_writer_in_target = peer_prefix(&target_version, obs.local.peer_id);
        if local_writer_in_target > self.verified_local_writer_counter {
            return Ok(ConvergenceDecision::NeedsWriterWitness {
                peer_id: obs.local.peer_id,
                counter: local_writer_in_target,
                progress,
            });
        }
        Ok(ConvergenceDecision::Converged(progress))
    }

    /// Re-verify the drained local space state after the replication session has stopped.
    /// Rejects any post-drain pending operations, `change_head < head`, identity drift,
    /// or uncovered target writers before `synced: true` can be returned.
    pub fn verify_drained_local(
        &self,
        final_local: &ItemSpaceState,
        target_version: &[ItemPeerVersion],
    ) -> std::result::Result<(), SyncError> {
        validate_space_state(&self.space, final_local)?;
        let Some((expected_epoch, expected_peer_id)) = &self.expected_local_identity else {
            return Err(SyncError::LocalEpochChanged);
        };
        if final_local.epoch != *expected_epoch || final_local.peer_id != *expected_peer_id {
            return Err(SyncError::LocalEpochChanged);
        }
        if final_local.head < self.last_local_head
            || final_local.change_head < self.last_local_change_head
        {
            return Err(SyncError::LocalJournalRegressed);
        }
        if let Some(remote_peer) = self.expected_remote_peer_id
            && final_local.peer_id == remote_peer
        {
            return Err(SyncError::WriterIdCollision {
                peer_id: final_local.peer_id,
            });
        }
        if let Some(remote_epoch) = &self.expected_remote_epoch
            && final_local.epoch == *remote_epoch
        {
            return Err(SyncError::WriterIdCollision {
                peer_id: final_local.peer_id,
            });
        }
        let missing = missing_operations(&final_local.applied_version, target_version);
        if !fully_applied(final_local)
            || missing != 0
            || !version_covers(&final_local.applied_version, target_version)
        {
            return Err(SyncError::PostDrainNotConverged {
                local_pending: final_local.pending,
                missing_operations: missing,
            });
        }
        let local_writer_in_target = peer_prefix(target_version, final_local.peer_id);
        if local_writer_in_target > self.verified_local_writer_counter {
            return Err(SyncError::WriterIdCollision {
                peer_id: final_local.peer_id,
            });
        }
        Ok(())
    }
}

fn check_distinct_replicas(
    local: &ItemSpaceState,
    remote: &ItemSpaceState,
) -> std::result::Result<(), SyncError> {
    if local.peer_id == remote.peer_id || local.epoch == remote.epoch {
        return Err(SyncError::WriterIdCollision {
            peer_id: local.peer_id,
        });
    }
    Ok(())
}

/// Minimum allowed `sync-init` poll interval in milliseconds.
pub const MIN_POLL_INTERVAL_MS: u64 = 10;
/// Maximum allowed `sync-init` poll interval in milliseconds.
pub const MAX_POLL_INTERVAL_MS: u64 = 5_000;
/// Default `sync-init` poll interval in milliseconds.
///
/// Uses the 5-second bound so large initial syncs avoid redundant 250ms remote
/// and SQLite `item_state` polls while `Owner::changes()` still wakes the loop
/// promptly as replicated batches commit.
pub const DEFAULT_POLL_INTERVAL_MS: u64 = 5_000;

/// Options controlling standalone initial sync, verification, and timeouts.
#[derive(Clone, Debug)]
pub struct SyncInitOptions {
    pub workspace_id: String,
    pub frozen_target: Option<FrozenTarget>,
    pub root_item_id: Option<String>,
    pub view_ids: Vec<String>,
    pub work_body_ids: Vec<String>,
    pub select_all_work_bodies: bool,
    pub timeout: Duration,
    pub poll_interval: Duration,
}

impl SyncInitOptions {
    pub fn validate(&self) -> std::result::Result<(), SyncError> {
        if self.workspace_id.is_empty()
            || self.workspace_id.len() > 128
            || self.workspace_id.contains('\0')
        {
            return Err(SyncError::InvalidInput("invalid workspace_id"));
        }
        if let Some(root) = &self.root_item_id
            && !is_canonical_uuid(root)
        {
            return Err(SyncError::InvalidInput(
                "--root-item-id requires a canonical UUID",
            ));
        }
        for id in &self.view_ids {
            if !is_canonical_uuid(id) {
                return Err(SyncError::InvalidInput("--view requires a canonical UUID"));
            }
        }
        for id in &self.work_body_ids {
            if !is_canonical_uuid(id) {
                return Err(SyncError::InvalidInput(
                    "--work-body requires a canonical UUID",
                ));
            }
        }
        if self.timeout.is_zero() {
            return Err(SyncError::InvalidInput(
                "--timeout-seconds must be at least 1",
            ));
        }
        if self.poll_interval < Duration::from_millis(MIN_POLL_INTERVAL_MS)
            || self.poll_interval > Duration::from_millis(MAX_POLL_INTERVAL_MS)
        {
            return Err(SyncError::InvalidInput(
                "--poll-interval-ms must be within 10..=5000",
            ));
        }
        if let Some(target) = &self.frozen_target {
            validate_version(&target.applied_version)?;
            if let Some(epoch) = &target.epoch
                && uuid::Uuid::parse_str(epoch).is_err()
            {
                return Err(SyncError::InvalidTargetVersion);
            }
        }
        Ok(())
    }
}

fn validate_route_and_peer_binding(
    options: &SyncInitOptions,
    route: &RouteConfig,
    peer: &PairingRecord,
) -> std::result::Result<(), SyncError> {
    route.validate()?;
    peer.validate()
        .map_err(|_| SyncError::InvalidInput("invalid candidate peer record"))?;
    if route.scope.app_id != "trove" || route.scope.workspace_id != options.workspace_id {
        return Err(SyncError::InvalidInput(
            "sync route scope must match trove app_id and workspace_id",
        ));
    }
    if route.cloud.is_some()
        || !peer.enabled
        || peer.route != PairingRoute::Https
        || peer.app_id != route.scope.app_id
        || peer.workspace_id != route.scope.workspace_id
        || peer.id != route.lan_pairing_id
    {
        return Err(SyncError::InvalidInput(
            "candidate peer record does not match sync route scope",
        ));
    }
    Ok(())
}

fn is_canonical_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|parsed| parsed.to_string() == value)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootCheckReport {
    pub checked: bool,
    pub ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    pub alive: bool,
    pub is_directory: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedView {
    pub item_id: String,
    pub view_id: String,
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewsCheckReport {
    pub checked: bool,
    pub ready: bool,
    pub expected_count: usize,
    pub verified_count: usize,
    pub total_discovered: usize,
    pub missing_ids: Vec<String>,
    pub views: Vec<VerifiedView>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkBodiesCheckReport {
    pub checked: bool,
    pub ready: bool,
    pub selected_count: usize,
    pub ready_count: usize,
    pub pending_ids: Vec<String>,
    pub missing_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationReport {
    pub root: RootCheckReport,
    pub views: ViewsCheckReport,
    pub work_bodies: WorkBodiesCheckReport,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyzeReport {
    pub executed: bool,
    pub elapsed_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BodyReadinessReport {
    pub ready: bool,
    pub total_alive_bodies: u64,
    pub selected_bodies: u64,
    pub ready_bodies: u64,
    pub unselected_bodies: u64,
    pub pending_bodies: u64,
    pub deleted_selected_bodies: u64,
    pub body_applied_version_digest: String,
}

impl From<&ItemBodySyncReadiness> for BodyReadinessReport {
    fn from(readiness: &ItemBodySyncReadiness) -> Self {
        Self {
            ready: readiness.is_ready(),
            total_alive_bodies: readiness.total_alive_bodies,
            selected_bodies: readiness.selected_bodies,
            ready_bodies: readiness.ready_bodies,
            unselected_bodies: readiness.unselected_bodies,
            pending_bodies: readiness.pending_bodies,
            deleted_selected_bodies: readiness.deleted_selected_bodies,
            body_applied_version_digest: readiness.body_applied_version_digest.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchReadinessReport {
    pub ready: bool,
    pub epoch: String,
    pub change_head: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_position: Option<u64>,
    pub elapsed_ms: u64,
}

/// Structured JSON summary emitted by `trove-daemon sync-init`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncInitReport {
    pub synced: bool,
    pub workspace_id: String,
    pub route_generation: u64,
    pub local_epoch: String,
    pub local_peer_id: u64,
    pub local_head: u64,
    pub local_change_head: u64,
    pub local_pending: u32,
    pub local_item_count: u64,
    pub local_edge_count: u64,
    pub local_applied_version: ItemVersion,
    pub remote_epoch: String,
    pub remote_peer_id: u64,
    pub target_applied_version: ItemVersion,
    pub frozen_target_used: bool,
    pub checks: VerificationReport,
    pub body_readiness: BodyReadinessReport,
    pub analyze: AnalyzeReport,
    pub search_readiness: SearchReadinessReport,
    pub session_drained: bool,
    pub search_warmup_deferred: bool,
    pub elapsed_ms: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct DeadlineCounters {
    missing_operations: u64,
    local_pending: u32,
    pending_work_bodies: usize,
}

async fn await_bounded<T, F>(
    host: &TroveHost,
    cancel: &CancellationToken,
    deadline: tokio::time::Instant,
    phase: &'static str,
    counters: DeadlineCounters,
    future: F,
) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    if cancel.is_cancelled() {
        return Err(Error::from(SyncError::Cancelled));
    }
    if tokio::time::Instant::now() >= deadline {
        return Err(Error::from(SyncError::DeadlineExceeded {
            phase,
            missing_operations: counters.missing_operations,
            local_pending: counters.local_pending,
            pending_work_bodies: counters.pending_work_bodies,
        }));
    }
    tokio::select! { biased;
        _ = cancel.cancelled() => Err(Error::from(SyncError::Cancelled)),
        error = host.wait_file_services_failure() => Err(error),
        _ = tokio::time::sleep_until(deadline) => Err(Error::from(SyncError::DeadlineExceeded {
            phase,
            missing_operations: counters.missing_operations,
            local_pending: counters.local_pending,
            pending_work_bodies: counters.pending_work_bodies,
        })),
        result = future => result,
    }
}

fn fatal_route_error(error: RouteError) -> bool {
    matches!(
        error,
        RouteError::InvalidInput
            | RouteError::PairingUnavailable
            | RouteError::Unauthenticated
            | RouteError::ScopeMismatch
            | RouteError::NodeMismatch
    )
}

fn map_connect_error(error: &ConnectError) -> RouteError {
    match error.code {
        ErrorCode::Unauthenticated => RouteError::Unauthenticated,
        ErrorCode::PermissionDenied => RouteError::ScopeMismatch,
        ErrorCode::DeadlineExceeded => RouteError::Timeout,
        _ => RouteError::Unavailable,
    }
}

fn check_route_terminal(session: &RouteSession) -> std::result::Result<(), SyncError> {
    let status = session.status();
    if matches!(status.phase, RoutePhase::Failed | RoutePhase::Closed) {
        return Err(SyncError::RouteFailed {
            error: status.last_error,
        });
    }
    if let Some(error) = status.last_error
        && fatal_route_error(error)
    {
        return Err(SyncError::Route(error));
    }
    Ok(())
}

struct PreflightLease {
    service_generation: String,
}

enum SessionOutcome {
    ReconnectRequired,
    Ready(Box<(ConvergenceProgress, VerificationReport)>),
}

/// Execute standalone initial sync against the single explicitly bound candidate peer.
///
/// Validates route/workspace binding up front, enables automatic `trove:work_body` body
/// selection, probes remote identity + `epoch` + writer-ID disjointness BEFORE enabling
/// replication on every connection (including reconnects), verifies all three readiness
/// invariants (graph vector-version coverage + `pending == 0`, `item_body_sync_readiness`,
/// and post-sync SQLite `ANALYZE` + search index catch-up), drains the `RouteSession`
/// cleanly, and re-verifies the drained local database state before reporting `synced: true`.
pub async fn run_sync_init(
    host: &TroveHost,
    route: RouteConfig,
    peer: PairingRecord,
    options: SyncInitOptions,
    progress: Option<&ProgressEmitter>,
    cancel: CancellationToken,
) -> Result<SyncInitReport> {
    options.validate()?;
    validate_route_and_peer_binding(&options, &route, &peer)?;

    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + options.timeout;
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: options.workspace_id.clone(),
    };
    let owner = host.files().owner();
    owner.set_auto_select_bodies(Some(crate::work_body_selection_policy()))?;
    let mut tracker = ConvergenceTracker::new(space.clone(), options.frozen_target.clone())?;

    if let Some(emitter) = progress {
        emitter.emit(ProgressUpdate {
            phase: "connecting",
            view: None,
            items_done: 0,
            pages_done: 0,
            pending: 0,
            cursor: ProgressCursor::Connecting {
                route_generation: 0,
            },
        })?;
    }

    let mut attempt_generation = 0u64;
    let (converged, checks) = loop {
        attempt_generation = attempt_generation
            .checked_add(1)
            .ok_or_else(|| Error::from(SyncError::Route(RouteError::Capacity)))?;

        // Step 1: Read-only preflight probe BEFORE enabling bidirectional replication.
        let preflight = match preflight_verify_peer(
            host,
            &owner,
            &route,
            &peer,
            &space,
            &mut tracker,
            attempt_generation,
            options.poll_interval,
            deadline,
            progress,
            &cancel,
        )
        .await
        {
            Ok(preflight) => preflight,
            Err(error) => {
                emit_failed(progress, FailureCursor::SyncFailed, 0, 0, 0);
                return Err(error);
            }
        };

        // Step 2: Open a single-generation replication session only after preflight passed.
        let session = RouteSession::open_fixed_with_item_sync(&owner, route.clone(), peer.clone())
            .await
            .map_err(|error| Error::from(SyncError::Route(error)))?;

        let session_result = drive_verified_session(
            host,
            &owner,
            &session,
            &space,
            &mut tracker,
            &options,
            attempt_generation,
            &preflight.service_generation,
            deadline,
            progress,
            &cancel,
        )
        .await;

        if let Some(emitter) = progress {
            let (items_done, pages_done, pending) = match &session_result {
                Ok(SessionOutcome::Ready(ready)) => (
                    ready.0.local_applied_ops,
                    ready.0.local_change_head,
                    ready.0.local_pending,
                ),
                _ => (0, 0, 0),
            };
            emitter.emit_best_effort(ProgressUpdate {
                phase: "draining",
                view: None,
                items_done,
                pages_done,
                pending,
                cursor: ProgressCursor::Draining,
            });
        }

        // Always drain the session unconditionally before returning or reconnecting.
        let drain_result = session
            .close()
            .await
            .map_err(|error| Error::from(SyncError::Route(error)));

        match Error::combine(session_result, drain_result) {
            Ok(SessionOutcome::Ready(ready)) => break *ready,
            Ok(SessionOutcome::ReconnectRequired) => continue,
            Err(error) => {
                emit_failed(progress, FailureCursor::SyncFailed, 0, 0, 0);
                return Err(error);
            }
        }
    };

    if !checks.root.ready {
        emit_failed(
            progress,
            FailureCursor::RootCheckFailed,
            converged.local_applied_ops,
            converged.local_change_head,
            converged.local_pending,
        );
        return Err(Error::from(SyncError::VerificationFailed(
            "root item check failed",
        )));
    }
    if !checks.views.ready {
        emit_failed(
            progress,
            FailureCursor::ViewsCheckFailed,
            converged.local_applied_ops,
            converged.local_change_head,
            converged.local_pending,
        );
        return Err(Error::from(SyncError::VerificationFailed(
            "view check failed",
        )));
    }
    if !checks.work_bodies.ready {
        emit_failed(
            progress,
            FailureCursor::WorkBodiesCheckFailed,
            converged.local_applied_ops,
            converged.local_change_head,
            converged.local_pending,
        );
        return Err(Error::from(SyncError::VerificationFailed(
            "work_body readiness check failed",
        )));
    }

    // Step 3: Re-read and validate the DRAINED local state before ANALYZE or `synced: true`.
    let final_local = await_bounded(
        host,
        &cancel,
        deadline,
        "post_drain",
        DeadlineCounters {
            missing_operations: 0,
            local_pending: converged.local_pending,
            pending_work_bodies: 0,
        },
        async { owner.item_state(space.clone()).await.map_err(Error::from) },
    )
    .await?;
    if let Err(error) = tracker.verify_drained_local(&final_local, &converged.target_version) {
        emit_failed(
            progress,
            FailureCursor::PostDrainFailed,
            version_total(&final_local.applied_version),
            final_local.change_head,
            final_local.pending,
        );
        return Err(Error::from(error));
    }

    let final_body_readiness = await_bounded(
        host,
        &cancel,
        deadline,
        "post_drain",
        DeadlineCounters {
            missing_operations: 0,
            local_pending: final_local.pending,
            pending_work_bodies: 0,
        },
        async {
            owner
                .item_body_sync_readiness(space.clone(), Some(vec![WORK_BODY_TYPE.into()]))
                .await
                .map_err(Error::from)
        },
    )
    .await?;
    if !final_body_readiness.is_ready() {
        emit_failed(
            progress,
            FailureCursor::WorkBodiesCheckFailed,
            version_total(&final_local.applied_version),
            final_local.change_head,
            final_local.pending,
        );
        return Err(Error::from(SyncError::VerificationFailed(
            "work_body readiness check failed",
        )));
    }
    let body_readiness = BodyReadinessReport::from(&final_body_readiness);

    let remote_epoch = tracker
        .expected_remote_epoch()
        .ok_or_else(|| Error::from(SyncError::InvalidSpaceState))?
        .to_owned();
    let remote_peer_id = tracker
        .expected_remote_peer_id
        .ok_or_else(|| Error::from(SyncError::InvalidSpaceState))?;

    if let Some(emitter) = progress {
        emitter.emit(ProgressUpdate {
            phase: "analyzing",
            view: None,
            items_done: version_total(&final_local.applied_version),
            pages_done: final_local.change_head,
            pending: final_local.pending,
            cursor: ProgressCursor::Analyzing {
                route_generation: converged.route_generation,
                local_head: final_local.head,
                local_change_head: final_local.change_head,
            },
        })?;
    }
    let analyze_ms = await_bounded(
        host,
        &cancel,
        deadline,
        "analyzing",
        DeadlineCounters::default(),
        run_sqlite_analyze(&owner),
    )
    .await?;

    if let Some(emitter) = progress {
        emitter.emit(ProgressUpdate {
            phase: "warming_search",
            view: None,
            items_done: version_total(&final_local.applied_version),
            pages_done: final_local.change_head,
            pending: final_local.pending,
            cursor: ProgressCursor::WarmingSearch {
                route_generation: converged.route_generation,
                local_head: final_local.head,
                local_change_head: final_local.change_head,
            },
        })?;
    }
    let search_started = Instant::now();
    let search_state = match await_bounded(
        host,
        &cancel,
        deadline,
        "warming_search",
        DeadlineCounters::default(),
        crate::search_warmup::catch_up_workspace(&owner, &options.workspace_id),
    )
    .await
    {
        Ok(state) => state,
        Err(error) => {
            emit_failed(
                progress,
                FailureCursor::SearchCheckFailed,
                version_total(&final_local.applied_version),
                final_local.change_head,
                final_local.pending,
            );
            return Err(error);
        }
    };
    let search_ready = search_state.is_fully_ready()
        && search_state.graph_version.epoch == final_local.epoch
        && search_state.graph_version.change_head >= final_local.change_head
        && search_state.body_cursor.epoch == final_body_readiness.body_change_cursor.epoch
        && search_state.body_cursor.position >= final_body_readiness.body_change_cursor.position;
    if !search_ready {
        emit_failed(
            progress,
            FailureCursor::SearchCheckFailed,
            version_total(&final_local.applied_version),
            final_local.change_head,
            final_local.pending,
        );
        return Err(Error::from(SyncError::VerificationFailed(
            "search index readiness check failed",
        )));
    }
    let (search_epoch, search_change_head) = match &search_state.search_version {
        Some(version) => (version.epoch.clone(), version.change_head),
        None => (
            search_state.graph_version.epoch.clone(),
            search_state.graph_version.change_head,
        ),
    };
    let search_readiness = SearchReadinessReport {
        ready: true,
        epoch: search_epoch,
        change_head: search_change_head,
        body_position: search_state
            .search_body_cursor
            .as_ref()
            .map(|cursor| cursor.position),
        elapsed_ms: u64::try_from(search_started.elapsed().as_millis()).unwrap_or(u64::MAX),
    };

    if let Some(emitter) = progress {
        emitter.emit(ProgressUpdate {
            phase: "ready",
            view: None,
            items_done: version_total(&final_local.applied_version),
            pages_done: final_local.change_head,
            pending: final_local.pending,
            cursor: ProgressCursor::Ready {
                route_generation: converged.route_generation,
                local_head: final_local.head,
                local_change_head: final_local.change_head,
                writers: final_local.applied_version.len(),
            },
        })?;
    }

    Ok(SyncInitReport {
        synced: true,
        workspace_id: options.workspace_id,
        route_generation: converged.route_generation,
        local_epoch: final_local.epoch,
        local_peer_id: final_local.peer_id,
        local_head: final_local.head,
        local_change_head: final_local.change_head,
        local_pending: final_local.pending,
        local_item_count: final_local.item_count,
        local_edge_count: final_local.edge_count,
        local_applied_version: final_local.applied_version,
        remote_epoch,
        remote_peer_id,
        target_applied_version: converged.target_version,
        frozen_target_used: options.frozen_target.is_some(),
        checks,
        body_readiness,
        analyze: AnalyzeReport {
            executed: true,
            elapsed_ms: analyze_ms,
        },
        search_readiness,
        session_drained: true,
        search_warmup_deferred: false,
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    })
}

fn emit_failed(
    progress: Option<&ProgressEmitter>,
    reason: FailureCursor,
    items_done: u64,
    pages_done: u64,
    pending: u32,
) {
    if let Some(emitter) = progress {
        emitter.emit_best_effort(ProgressUpdate {
            phase: "failed",
            view: None,
            items_done,
            pages_done,
            pending,
            cursor: ProgressCursor::Failed(reason),
        });
    }
}

#[allow(clippy::too_many_arguments)]
async fn preflight_verify_peer(
    host: &TroveHost,
    owner: &Arc<Owner>,
    route: &RouteConfig,
    peer: &PairingRecord,
    space: &ItemSpaceKey,
    tracker: &mut ConvergenceTracker,
    attempt_generation: u64,
    poll_interval: Duration,
    deadline: tokio::time::Instant,
    progress: Option<&ProgressEmitter>,
    cancel: &CancellationToken,
) -> Result<PreflightLease> {
    let phase = if attempt_generation == 1 {
        "connecting"
    } else {
        "reconnecting"
    };
    loop {
        let local = await_bounded(
            host,
            cancel,
            deadline,
            phase,
            DeadlineCounters::default(),
            async { owner.item_state(space.clone()).await.map_err(Error::from) },
        )
        .await?;

        if let Some(emitter) = progress {
            let cursor = if attempt_generation == 1 {
                ProgressCursor::Connecting {
                    route_generation: attempt_generation,
                }
            } else {
                ProgressCursor::Reconnecting {
                    route_generation: attempt_generation,
                    local_head: local.head,
                    local_change_head: local.change_head,
                }
            };
            emitter.emit(ProgressUpdate {
                phase,
                view: None,
                items_done: version_total(&local.applied_version),
                pages_done: local.change_head,
                pending: local.pending,
                cursor,
            })?;
        }

        match probe_remote_once(
            host,
            owner,
            route,
            peer,
            space,
            &local,
            tracker,
            attempt_generation,
            deadline,
            cancel,
            phase,
        )
        .await?
        {
            Ok(identity) => {
                return Ok(PreflightLease {
                    service_generation: identity.service_generation,
                });
            }
            Err(route_error) if fatal_route_error(route_error) => {
                return Err(Error::from(SyncError::Route(route_error)));
            }
            Err(_) => {
                // Transient transport error during preflight: wait until next poll or deadline.
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(Error::from(SyncError::DeadlineExceeded {
                        phase,
                        missing_operations: 0,
                        local_pending: local.pending,
                        pending_work_bodies: 0,
                    }));
                }
                let wait = (deadline - now).min(poll_interval);
                await_bounded(
                    host,
                    cancel,
                    deadline,
                    phase,
                    DeadlineCounters {
                        local_pending: local.pending,
                        ..Default::default()
                    },
                    async {
                        tokio::time::sleep(wait).await;
                        Ok(())
                    },
                )
                .await?;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn probe_remote_once(
    host: &TroveHost,
    owner: &Arc<Owner>,
    route: &RouteConfig,
    peer: &PairingRecord,
    space: &ItemSpaceKey,
    local: &ItemSpaceState,
    tracker: &mut ConvergenceTracker,
    attempt_generation: u64,
    deadline: tokio::time::Instant,
    cancel: &CancellationToken,
    phase: &'static str,
) -> Result<std::result::Result<PeerIdentity, RouteError>> {
    let client = Client::peer(&peer.base_url, &peer.trusted_cert_pem, &peer.bearer_token)
        .map_err(|_| Error::from(SyncError::Route(RouteError::InvalidInput)))?;

    let probe_result = await_bounded(
        host,
        cancel,
        deadline,
        phase,
        DeadlineCounters {
            local_pending: local.pending,
            ..Default::default()
        },
        async {
            let identity = match client.peer_identity(route.scope.clone()).await {
                Ok(identity) => identity,
                Err(error) => return Ok(Err(map_connect_error(&error))),
            };
            if identity.app_id != route.scope.app_id
                || identity.workspace_id != route.scope.workspace_id
            {
                return Ok(Err(RouteError::ScopeMismatch));
            }
            if identity.node_id != route.target_node_id {
                return Ok(Err(RouteError::NodeMismatch));
            }
            if identity.service_generation.is_empty() {
                return Ok(Err(RouteError::InvalidInput));
            }
            let remote_state = match client.item_state(space.clone()).await {
                Ok(state) => state,
                Err(error) => return Ok(Err(map_connect_error(&error))),
            };
            // Verify epoch continuity and distinct replica identities BEFORE replication starts.
            tracker
                .check_preflight(local, &remote_state, attempt_generation)
                .map_err(Error::from)?;

            // If remote already carries operations attributed to our own writer peer_id,
            // prove exact manifest identity BEFORE opening a replication lease.
            let remote_counter_for_local =
                peer_prefix(&remote_state.applied_version, local.peer_id);
            if remote_counter_for_local > tracker.verified_local_writer_counter {
                let Some(local_manifest) = find_local_manifest_for_writer(
                    owner,
                    space,
                    local.peer_id,
                    remote_counter_for_local,
                )
                .await?
                else {
                    return Err(Error::from(SyncError::WriterIdCollision {
                        peer_id: local.peer_id,
                    }));
                };
                let remote_manifest = match client
                    .item_manifest(GetItemManifest {
                        space: space.clone(),
                        batch_id: local_manifest.batch_id.clone(),
                    })
                    .await
                {
                    Ok(manifest) => manifest,
                    Err(error) => return Ok(Err(map_connect_error(&error))),
                };
                if remote_manifest.as_ref() != Some(&local_manifest) {
                    return Err(Error::from(SyncError::WriterIdCollision {
                        peer_id: local.peer_id,
                    }));
                }
                tracker.record_verified_local_writer(local.peer_id, remote_counter_for_local);
            }
            Ok(Ok(identity))
        },
    )
    .await;

    // Always close the read-only probe client before returning, even on timeout/cancel.
    client.close().await;
    probe_result
}

#[allow(clippy::too_many_arguments)]
async fn drive_verified_session(
    host: &TroveHost,
    owner: &Arc<Owner>,
    session: &RouteSession,
    space: &ItemSpaceKey,
    tracker: &mut ConvergenceTracker,
    options: &SyncInitOptions,
    attempt_generation: u64,
    verified_service_generation: &str,
    deadline: tokio::time::Instant,
    progress: Option<&ProgressEmitter>,
    cancel: &CancellationToken,
) -> Result<SessionOutcome> {
    loop {
        let converged = match wait_for_convergence(
            host,
            owner,
            session,
            space,
            tracker,
            attempt_generation,
            verified_service_generation,
            options.poll_interval,
            deadline,
            progress,
            cancel,
        )
        .await?
        {
            Some(converged) => converged,
            None => return Ok(SessionOutcome::ReconnectRequired),
        };

        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "verifying_root",
                view: None,
                items_done: converged.local_applied_ops,
                pages_done: converged.local_change_head,
                pending: converged.local_pending,
                cursor: ProgressCursor::VerifyingRoot {
                    route_generation: attempt_generation,
                    local_head: converged.local_head,
                    local_change_head: converged.local_change_head,
                },
            })?;
        }
        let root_check = await_bounded(
            host,
            cancel,
            deadline,
            "verifying_root",
            DeadlineCounters {
                local_pending: converged.local_pending,
                ..Default::default()
            },
            verify_root(owner, space, options.root_item_id.as_deref()),
        )
        .await?;

        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "verifying_views",
                view: None,
                items_done: converged.local_applied_ops,
                pages_done: converged.local_change_head,
                pending: converged.local_pending,
                cursor: ProgressCursor::VerifyingViews {
                    route_generation: attempt_generation,
                    expected: options.view_ids.len(),
                },
            })?;
        }
        let views_check = await_bounded(
            host,
            cancel,
            deadline,
            "verifying_views",
            DeadlineCounters {
                local_pending: converged.local_pending,
                ..Default::default()
            },
            verify_views(owner, &options.workspace_id, &options.view_ids),
        )
        .await?;

        let Some(work_bodies_check) = sync_and_verify_work_bodies(
            host,
            owner,
            session,
            space,
            tracker,
            options,
            attempt_generation,
            verified_service_generation,
            deadline,
            progress,
            cancel,
        )
        .await?
        else {
            return Ok(SessionOutcome::ReconnectRequired);
        };

        let checks = VerificationReport {
            root: root_check,
            views: views_check,
            work_bodies: work_bodies_check,
        };

        // Always re-query remote and local state after verification (even when zero work_body
        // items were selected) to confirm epoch continuity, route generation stability, and
        // convergence against the latest live or frozen target.
        let Some(lease) = active_single_lease(session, verified_service_generation)? else {
            return Ok(SessionOutcome::ReconnectRequired);
        };
        let remote = match await_bounded(
            host,
            cancel,
            deadline,
            "verifying_convergence",
            DeadlineCounters::default(),
            async { Ok(lease.client().item_state(space.clone()).await) },
        )
        .await?
        {
            Ok(remote) => remote,
            Err(error) => {
                handle_lease_error(session, &lease, &error)?;
                return Ok(SessionOutcome::ReconnectRequired);
            }
        };
        let local = await_bounded(
            host,
            cancel,
            deadline,
            "verifying_convergence",
            DeadlineCounters::default(),
            async { owner.item_state(space.clone()).await.map_err(Error::from) },
        )
        .await?;

        match tracker
            .evaluate(&ConvergenceObservation {
                local,
                remote,
                route_generation: attempt_generation,
            })
            .map_err(Error::from)?
        {
            ConvergenceDecision::Converged(post)
                if post.local_change_head == converged.local_change_head
                    && post.target_version == converged.target_version =>
            {
                return Ok(SessionOutcome::Ready(Box::new((post, checks))));
            }
            ConvergenceDecision::NeedsWriterWitness {
                peer_id, counter, ..
            } => {
                if !verify_shared_local_writer_witness(
                    host, owner, session, &lease, space, peer_id, counter, deadline, cancel,
                )
                .await?
                {
                    return Ok(SessionOutcome::ReconnectRequired);
                }
                tracker.record_verified_local_writer(peer_id, counter);
                // Re-loop to verify a clean post-witness state.
            }
            ConvergenceDecision::Converged(_) | ConvergenceDecision::InProgress(_) => {
                // Local or live remote state advanced while verifying; re-converge & re-verify.
            }
        }
    }
}

/// Ensure this `RouteSession` remains on its single preflight-verified connection (`generation == 1`
/// and identical `service_generation`). Any disconnect or reconnect transition returns `Ok(None)`
/// so the caller closes the session and runs a fresh read-only preflight probe before replicating.
fn active_single_lease(
    session: &RouteSession,
    verified_service_generation: &str,
) -> Result<Option<RouteLease>> {
    check_route_terminal(session).map_err(Error::from)?;
    let status = session.status();
    if status.phase == RoutePhase::Reconnecting || status.generation > 1 {
        return Ok(None);
    }
    let Some(lease) = session.current() else {
        return Ok(None);
    };
    if lease.generation != 1 || lease.identity.service_generation != verified_service_generation {
        return Ok(None);
    }
    Ok(Some(lease))
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_convergence(
    host: &TroveHost,
    owner: &Arc<Owner>,
    session: &RouteSession,
    space: &ItemSpaceKey,
    tracker: &mut ConvergenceTracker,
    attempt_generation: u64,
    verified_service_generation: &str,
    poll_interval: Duration,
    deadline: tokio::time::Instant,
    progress: Option<&ProgressEmitter>,
    cancel: &CancellationToken,
) -> Result<Option<ConvergenceProgress>> {
    let mut changes = owner.changes();
    let mut route_watch = session.watch();
    let mut seen_connected = false;
    let mut counters = DeadlineCounters::default();

    loop {
        if cancel.is_cancelled() {
            return Err(Error::from(SyncError::Cancelled));
        }
        check_route_terminal(session).map_err(Error::from)?;
        let status = session.status();
        if status.phase == RoutePhase::Reconnecting || status.generation > 1 {
            return Ok(None);
        }
        changes.borrow_and_update().clone()?;

        if let Some(lease) = session.current() {
            if lease.generation != 1
                || lease.identity.service_generation != verified_service_generation
            {
                return Ok(None);
            }
            seen_connected = true;

            let started = tokio::time::Instant::now();
            let remote = match await_bounded(host, cancel, deadline, "syncing", counters, async {
                Ok(lease.client().item_state(space.clone()).await)
            })
            .await?
            {
                Ok(remote) => remote,
                Err(error) => {
                    handle_lease_error(session, &lease, &error)?;
                    return Ok(None);
                }
            };
            let remote_ms = started.elapsed().as_millis();
            let remote_change_head = remote.change_head;
            let local = await_bounded(host, cancel, deadline, "syncing", counters, async {
                owner.item_state(space.clone()).await.map_err(Error::from)
            })
            .await?;

            let decision = tracker
                .evaluate(&ConvergenceObservation {
                    local,
                    remote,
                    route_generation: attempt_generation,
                })
                .map_err(Error::from)?;

            let (phase, sample) = match &decision {
                ConvergenceDecision::Converged(summary) => ("converged", summary),
                ConvergenceDecision::NeedsWriterWitness { progress, .. } => {
                    ("writer_witness", progress)
                }
                ConvergenceDecision::InProgress(summary) => ("waiting", summary),
            };
            tracing::info!(target: "trove::sync", operation = "initial_convergence", phase,
                route_generation = attempt_generation, remote_change_head, remote_ms,
                change_head = sample.local_change_head, pending = sample.local_pending,
                remote_pending = sample.remote_pending, missing_operations = sample.missing_operations,
                covers_target = sample.covers_target, elapsed_ms = started.elapsed().as_millis());
            match decision {
                ConvergenceDecision::Converged(summary) => {
                    if let Some(emitter) = progress {
                        emitter.emit(ProgressUpdate {
                            phase: "syncing",
                            view: None,
                            items_done: summary.local_applied_ops,
                            pages_done: summary.local_change_head,
                            pending: summary.local_pending,
                            cursor: ProgressCursor::Syncing {
                                route_generation: attempt_generation,
                                local_head: summary.local_head,
                                local_change_head: summary.local_change_head,
                                missing_operations: 0,
                                writers: summary.target_version.len(),
                            },
                        })?;
                    }
                    return Ok(Some(summary));
                }
                ConvergenceDecision::NeedsWriterWitness {
                    peer_id,
                    counter,
                    progress: summary,
                } => {
                    counters.missing_operations = summary.missing_operations;
                    counters.local_pending = summary.local_pending;
                    if !verify_shared_local_writer_witness(
                        host, owner, session, &lease, space, peer_id, counter, deadline, cancel,
                    )
                    .await?
                    {
                        return Ok(None);
                    }
                    tracker.record_verified_local_writer(peer_id, counter);
                    continue;
                }
                ConvergenceDecision::InProgress(summary) => {
                    counters.missing_operations = summary.missing_operations;
                    counters.local_pending = summary.local_pending;
                    if let Some(emitter) = progress {
                        emitter.emit(ProgressUpdate {
                            phase: "syncing",
                            view: None,
                            items_done: summary.local_applied_ops,
                            pages_done: summary.local_change_head,
                            pending: summary.local_pending,
                            cursor: ProgressCursor::Syncing {
                                route_generation: attempt_generation,
                                local_head: summary.local_head,
                                local_change_head: summary.local_change_head,
                                missing_operations: summary.missing_operations,
                                writers: summary.target_version.len(),
                            },
                        })?;
                    }
                }
            }
        } else if seen_connected {
            return Ok(None);
        } else {
            let local = await_bounded(host, cancel, deadline, "connecting", counters, async {
                owner.item_state(space.clone()).await.map_err(Error::from)
            })
            .await?;
            counters.local_pending = local.pending;
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::from(SyncError::DeadlineExceeded {
                phase: "syncing",
                missing_operations: counters.missing_operations,
                local_pending: counters.local_pending,
                pending_work_bodies: 0,
            }));
        }
        let wait = (deadline - now).min(poll_interval);
        tokio::select! { biased;
            _ = cancel.cancelled() => return Err(Error::from(SyncError::Cancelled)),
            error = host.wait_file_services_failure() => return Err(error),
            _ = tokio::time::sleep(wait) => {}
            changed = changes.changed() => {
                changed.map_err(|_| Error::Invalid("local organization stream stopped"))?;
            }
            status = route_watch.next() => {
                match status {
                    Some(status) if status.phase == RoutePhase::Reconnecting || status.generation > 1 => {
                        return Ok(None);
                    }
                    None => check_route_terminal(session).map_err(Error::from)?,
                    Some(_) => {}
                }
            }
        }
    }
}

/// Prove that the remote peer holds the exact same manifest for `(peer_id, counter)` as the
/// local journal. Returns `Ok(true)` if verified, `Ok(false)` on transient transport failure
/// requiring reconnect, or `Err(WriterIdCollision)` if the manifests disagree or are absent.
#[allow(clippy::too_many_arguments)]
async fn verify_shared_local_writer_witness(
    host: &TroveHost,
    owner: &Arc<Owner>,
    session: &RouteSession,
    lease: &RouteLease,
    space: &ItemSpaceKey,
    peer_id: u64,
    counter: u32,
    deadline: tokio::time::Instant,
    cancel: &CancellationToken,
) -> Result<bool> {
    let local_manifest = await_bounded(
        host,
        cancel,
        deadline,
        "verifying_writer_witness",
        DeadlineCounters::default(),
        find_local_manifest_for_writer(owner, space, peer_id, counter),
    )
    .await?;

    let Some(local_manifest) = local_manifest else {
        return Err(Error::from(SyncError::WriterIdCollision { peer_id }));
    };

    let remote_manifest = match await_bounded(
        host,
        cancel,
        deadline,
        "verifying_writer_witness",
        DeadlineCounters::default(),
        async {
            Ok(lease
                .client()
                .item_manifest(GetItemManifest {
                    space: space.clone(),
                    batch_id: local_manifest.batch_id.clone(),
                })
                .await)
        },
    )
    .await?
    {
        Ok(manifest) => manifest,
        Err(error) => {
            handle_lease_error(session, lease, &error)?;
            return Ok(false);
        }
    };

    if remote_manifest.as_ref() == Some(&local_manifest) {
        Ok(true)
    } else {
        Err(Error::from(SyncError::WriterIdCollision { peer_id }))
    }
}

async fn find_local_manifest_for_writer(
    owner: &Arc<Owner>,
    space: &ItemSpaceKey,
    peer_id: u64,
    counter: u32,
) -> Result<Option<ItemManifest>> {
    let state = owner.item_state(space.clone()).await?;
    let mut after = 0u64;
    loop {
        if after >= state.head {
            return Ok(None);
        }
        let page = owner
            .item_page(PageItems {
                space: space.clone(),
                epoch: Some(state.epoch.clone()),
                after,
                limit: 16,
            })
            .await?;
        for entry in page.entries {
            if entry.manifest.writer.peer_id == peer_id && entry.manifest.writer.counter == counter
            {
                return Ok(Some(entry.manifest));
            }
        }
        if !page.has_more || page.through <= after {
            return Ok(None);
        }
        after = page.through;
    }
}

fn handle_lease_error(
    session: &RouteSession,
    lease: &RouteLease,
    error: &ConnectError,
) -> Result<()> {
    let mapped = map_connect_error(error);
    let _ = session.report_failure(lease.generation, mapped);
    if fatal_route_error(mapped) {
        return Err(Error::from(SyncError::Route(mapped)));
    }
    Ok(())
}

async fn verify_root(
    owner: &Arc<Owner>,
    space: &ItemSpaceKey,
    root_item_id: Option<&str>,
) -> Result<RootCheckReport> {
    let Some(root_id) = root_item_id else {
        return Ok(RootCheckReport {
            checked: false,
            ready: true,
            item_id: None,
            alive: false,
            is_directory: false,
            error: None,
        });
    };
    match owner
        .item_get(GetItem {
            space: space.clone(),
            item_id: root_id.to_owned(),
        })
        .await
    {
        Ok(item) => {
            let alive = item.summary.alive;
            let is_directory = item.summary.kind == ItemContentKind::Metadata
                && item.summary.types.iter().any(|ty| ty == DIRECTORY_TYPE);
            let ready = alive && is_directory;
            let error = if ready {
                None
            } else if !alive {
                Some("root item is deleted".into())
            } else {
                Some("root item is not a metadata directory".into())
            };
            Ok(RootCheckReport {
                checked: true,
                ready,
                item_id: Some(root_id.to_owned()),
                alive,
                is_directory,
                error,
            })
        }
        Err(error) if error.code == ErrorCode::NotFound => Ok(RootCheckReport {
            checked: true,
            ready: false,
            item_id: Some(root_id.to_owned()),
            alive: false,
            is_directory: false,
            error: Some("root item not found".into()),
        }),
        Err(error) => Err(error.into()),
    }
}

async fn verify_views(
    owner: &Arc<Owner>,
    workspace_id: &str,
    expected_ids: &[String],
) -> Result<ViewsCheckReport> {
    let library = Library::local(owner.clone(), workspace_id);
    let views = library.view_store();

    // Retry briefly if a concurrent replication batch advances change_head mid-page.
    let discovered = {
        let mut attempt = 0u8;
        loop {
            match list_all_views(&views).await {
                Ok(list) => break list,
                Err(error) if error.code == ErrorCode::Aborted && attempt < 3 => {
                    attempt += 1;
                }
                Err(error) => return Err(error.into()),
            }
        }
    };

    let by_id: BTreeMap<String, VerifiedView> = discovered
        .into_iter()
        .map(|view| (view.item_id.clone(), view))
        .collect();

    let mut missing_ids = Vec::new();
    let mut verified_expected = 0usize;
    let unique_expected: BTreeSet<&str> = expected_ids.iter().map(String::as_str).collect();
    for id in &unique_expected {
        if by_id.contains_key(*id) {
            verified_expected += 1;
        } else {
            match views.get((*id).to_owned()).await {
                Ok(_) => verified_expected += 1,
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::NotFound | ErrorCode::InvalidArgument | ErrorCode::DataLoss
                    ) =>
                {
                    missing_ids.push((*id).to_owned());
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    let total_discovered = by_id.len();
    let verified_count = if unique_expected.is_empty() {
        total_discovered
    } else {
        verified_expected
    };
    Ok(ViewsCheckReport {
        checked: true,
        ready: missing_ids.is_empty(),
        expected_count: unique_expected.len(),
        verified_count,
        total_discovered,
        missing_ids,
        views: by_id.into_values().collect(),
    })
}

async fn list_all_views(
    views: &trove_core::library::views::ViewStore<'_>,
) -> std::result::Result<Vec<VerifiedView>, ConnectError> {
    let mut after = String::new();
    let mut out = Vec::new();
    loop {
        let page = views.list(after.clone(), 128).await?;
        for record in page.entries {
            let view_id = record
                .spec
                .mount
                .as_ref()
                .map(|mount| mount.definition.identity.id.clone())
                .unwrap_or_else(|| record.spec.name.clone());
            out.push(VerifiedView {
                item_id: record.item_id,
                view_id,
                enabled: record.enabled,
            });
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn sync_and_verify_work_bodies(
    host: &TroveHost,
    owner: &Arc<Owner>,
    session: &RouteSession,
    space: &ItemSpaceKey,
    tracker: &mut ConvergenceTracker,
    options: &SyncInitOptions,
    attempt_generation: u64,
    verified_service_generation: &str,
    deadline: tokio::time::Instant,
    progress: Option<&ProgressEmitter>,
    cancel: &CancellationToken,
) -> Result<Option<WorkBodiesCheckReport>> {
    let missing_ids = await_bounded(
        host,
        cancel,
        deadline,
        "syncing_work_bodies",
        DeadlineCounters::default(),
        validate_explicit_work_body_ids(owner, space, &options.work_body_ids),
    )
    .await?;

    if !missing_ids.is_empty() {
        return Ok(Some(WorkBodiesCheckReport {
            checked: true,
            ready: false,
            selected_count: options
                .work_body_ids
                .len()
                .saturating_sub(missing_ids.len()),
            ready_count: 0,
            pending_ids: Vec::new(),
            missing_ids,
        }));
    }

    // Reconcile automatic selection for every alive `trove:work_body` item
    // (and unselect any deleted tombstones) via the paginated weft-core API.
    let policy = crate::work_body_selection_policy();
    let semantic_filter = Some(vec![WORK_BODY_TYPE.to_owned()]);
    await_bounded(
        host,
        cancel,
        deadline,
        "syncing_work_bodies",
        DeadlineCounters::default(),
        async {
            owner
                .select_missing_item_bodies(space.clone(), policy.clone())
                .await
                .map_err(Error::from)
        },
    )
    .await?;

    let mut changes = owner.changes();
    let mut route_watch = session.watch();

    loop {
        if cancel.is_cancelled() {
            return Err(Error::from(SyncError::Cancelled));
        }
        let Some(lease) = active_single_lease(session, verified_service_generation)? else {
            return Ok(None);
        };
        changes.borrow_and_update().clone()?;

        let mut readiness = await_bounded(
            host,
            cancel,
            deadline,
            "syncing_work_bodies",
            DeadlineCounters::default(),
            async {
                owner
                    .item_body_sync_readiness(space.clone(), semantic_filter.clone())
                    .await
                    .map_err(Error::from)
            },
        )
        .await?;
        if readiness.unselected_bodies > 0 || readiness.deleted_selected_bodies > 0 {
            await_bounded(
                host,
                cancel,
                deadline,
                "syncing_work_bodies",
                DeadlineCounters {
                    pending_work_bodies: usize::try_from(
                        readiness.unselected_bodies + readiness.pending_bodies,
                    )
                    .unwrap_or(usize::MAX),
                    ..Default::default()
                },
                async {
                    owner
                        .select_missing_item_bodies(space.clone(), policy.clone())
                        .await
                        .map_err(Error::from)
                },
            )
            .await?;
            readiness = await_bounded(
                host,
                cancel,
                deadline,
                "syncing_work_bodies",
                DeadlineCounters::default(),
                async {
                    owner
                        .item_body_sync_readiness(space.clone(), semantic_filter.clone())
                        .await
                        .map_err(Error::from)
                },
            )
            .await?;
        }

        let local_pending_bodies = usize::try_from(
            readiness
                .unselected_bodies
                .saturating_add(readiness.pending_bodies)
                .saturating_add(readiness.deleted_selected_bodies),
        )
        .unwrap_or(usize::MAX);
        let counters = DeadlineCounters {
            local_pending: readiness.graph_pending,
            pending_work_bodies: local_pending_bodies,
            ..Default::default()
        };

        let remote_space = match await_bounded(
            host,
            cancel,
            deadline,
            "syncing_work_bodies",
            counters,
            async { Ok(lease.client().item_state(space.clone()).await) },
        )
        .await?
        {
            Ok(remote_space) => remote_space,
            Err(error) => {
                handle_lease_error(session, &lease, &error)?;
                return Ok(None);
            }
        };
        tracker
            .check_remote_continuity(&remote_space, attempt_generation)
            .map_err(Error::from)?;

        let total_alive = usize::try_from(readiness.total_alive_bodies).unwrap_or(usize::MAX);
        let mut ready_count = usize::try_from(readiness.ready_bodies).unwrap_or(usize::MAX);
        let mut pending_count = local_pending_bodies;

        if readiness.is_ready() {
            if readiness.total_alive_bodies == 0 && options.work_body_ids.is_empty() {
                if let Some(emitter) = progress {
                    emitter.emit(ProgressUpdate {
                        phase: "syncing_work_bodies",
                        view: None,
                        items_done: 0,
                        pages_done: 0,
                        pending: 0,
                        cursor: ProgressCursor::SyncingWorkBodies { ready: 0, total: 0 },
                    })?;
                }
                return Ok(Some(WorkBodiesCheckReport {
                    checked: true,
                    ready: true,
                    selected_count: 0,
                    ready_count: 0,
                    pending_ids: Vec::new(),
                    missing_ids: Vec::new(),
                }));
            }

            let ordered_ids = await_bounded(
                host,
                cancel,
                deadline,
                "syncing_work_bodies",
                counters,
                collect_alive_work_body_ids(owner, space, &options.work_body_ids),
            )
            .await?;

            let (batch_ready, mut pending_ids) = match await_bounded(
                host,
                cancel,
                deadline,
                "syncing_work_bodies",
                counters,
                async { Ok(check_body_batch_readiness(owner, &lease, space, &ordered_ids).await) },
            )
            .await?
            {
                Ok(batch) => batch,
                Err(error) => {
                    handle_lease_error(session, &lease, &error)?;
                    return Ok(None);
                }
            };
            ready_count = batch_ready;
            pending_count = pending_ids.len();

            if pending_ids.is_empty() {
                let unready = await_bounded(
                    host,
                    cancel,
                    deadline,
                    "syncing_work_bodies",
                    counters,
                    async {
                        let mut unready = Vec::new();
                        for id in &ordered_ids {
                            let snapshot = owner
                                .item_body_get(ItemBodyKey {
                                    space: space.clone(),
                                    item_id: id.clone(),
                                })
                                .await?;
                            if snapshot.state.availability != ItemBodyAvailability::Ready
                                || snapshot.state.pending != 0
                                || snapshot.text.is_none()
                            {
                                unready.push(id.clone());
                            }
                        }
                        Ok(unready)
                    },
                )
                .await?;
                pending_ids = unready;
                pending_count = pending_ids.len();
                if pending_ids.is_empty() {
                    if let Some(emitter) = progress {
                        emitter.emit(ProgressUpdate {
                            phase: "syncing_work_bodies",
                            view: None,
                            items_done: ordered_ids.len() as u64,
                            pages_done: ordered_ids.len() as u64,
                            pending: 0,
                            cursor: ProgressCursor::SyncingWorkBodies {
                                ready: ordered_ids.len(),
                                total: ordered_ids.len(),
                            },
                        })?;
                    }
                    return Ok(Some(WorkBodiesCheckReport {
                        checked: true,
                        ready: true,
                        selected_count: usize::try_from(readiness.selected_bodies)
                            .unwrap_or(ordered_ids.len()),
                        ready_count: usize::try_from(readiness.ready_bodies)
                            .unwrap_or(ordered_ids.len()),
                        pending_ids: Vec::new(),
                        missing_ids: Vec::new(),
                    }));
                }
            }
        }

        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "syncing_work_bodies",
                view: None,
                items_done: ready_count as u64,
                pages_done: total_alive as u64,
                pending: u32::try_from(pending_count).unwrap_or(u32::MAX),
                cursor: ProgressCursor::SyncingWorkBodies {
                    ready: ready_count,
                    total: total_alive,
                },
            })?;
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::from(SyncError::DeadlineExceeded {
                phase: "syncing_work_bodies",
                missing_operations: 0,
                local_pending: readiness.graph_pending,
                pending_work_bodies: pending_count,
            }));
        }
        let wait = (deadline - now).min(options.poll_interval);
        tokio::select! { biased;
            _ = cancel.cancelled() => return Err(Error::from(SyncError::Cancelled)),
            error = host.wait_file_services_failure() => return Err(error),
            _ = tokio::time::sleep(wait) => {}
            changed = changes.changed() => {
                changed.map_err(|_| Error::Invalid("local organization stream stopped"))?;
            }
            status = route_watch.next() => {
                match status {
                    Some(status) if status.phase == RoutePhase::Reconnecting || status.generation > 1 => {
                        return Ok(None);
                    }
                    None => check_route_terminal(session).map_err(Error::from)?,
                    Some(_) => {}
                }
            }
        }
    }
}

async fn validate_explicit_work_body_ids(
    owner: &Arc<Owner>,
    space: &ItemSpaceKey,
    explicit_ids: &[String],
) -> Result<Vec<String>> {
    let mut missing_ids = Vec::new();
    for id in explicit_ids {
        match owner
            .item_get(GetItem {
                space: space.clone(),
                item_id: id.clone(),
            })
            .await
        {
            Ok(item)
                if item.summary.alive
                    && item.summary.kind == ItemContentKind::Text
                    && item.summary.types.iter().any(|ty| ty == WORK_BODY_TYPE) => {}
            Ok(_) => missing_ids.push(id.clone()),
            Err(error) if error.code == ErrorCode::NotFound => missing_ids.push(id.clone()),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(missing_ids)
}

async fn collect_alive_work_body_ids(
    owner: &Arc<Owner>,
    space: &ItemSpaceKey,
    explicit_ids: &[String],
) -> Result<Vec<String>> {
    let mut target_ids: BTreeSet<String> = explicit_ids.iter().cloned().collect();
    let mut after = String::new();
    loop {
        let page = owner
            .item_query(QueryItems {
                space: space.clone(),
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![WORK_BODY_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after: after.clone(),
                limit: 128,
            })
            .await?;
        for entry in page.entries {
            if entry.item.alive && entry.item.kind == ItemContentKind::Text {
                target_ids.insert(entry.item.id);
            }
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    Ok(target_ids.into_iter().collect())
}

async fn check_body_batch_readiness(
    owner: &Arc<Owner>,
    lease: &RouteLease,
    space: &ItemSpaceKey,
    ids: &[String],
) -> std::result::Result<(usize, Vec<String>), ConnectError> {
    let mut ready_count = 0usize;
    let mut pending_ids = Vec::new();
    let chunk_size = MAX_ITEM_BODY_HEADS as usize;
    for chunk in ids.chunks(chunk_size) {
        let req = ReadItemBodyStates {
            space: space.clone(),
            item_ids: chunk.to_vec(),
        };
        let remote = lease.client().item_body_states(req.clone()).await?;
        let local = owner.item_body_states(req).await?;
        if remote.entries.len() != chunk.len() || local.entries.len() != chunk.len() {
            return Err(ConnectError::data_loss("body state batch size mismatch"));
        }
        for ((id, local_state), remote_state) in chunk
            .iter()
            .zip(local.entries.iter())
            .zip(remote.entries.iter())
        {
            if body_is_ready(local_state, remote_state) {
                ready_count += 1;
            } else {
                pending_ids.push(id.clone());
            }
        }
    }
    Ok((ready_count, pending_ids))
}

/// Run SQLite `ANALYZE` through the shared `Owner` actor so index statistics are fresh
/// before the resident daemon opens the library.
pub async fn run_sqlite_analyze(owner: &Arc<Owner>) -> Result<u64> {
    use weft_storage::sea_orm::{ConnectionTrait, DbBackend};
    let started = Instant::now();
    owner
        .storage(|store| {
            Box::pin(async move {
                if store.connection().get_database_backend() == DbBackend::Sqlite {
                    store
                        .connection()
                        .execute_unprepared("ANALYZE")
                        .await
                        .map_err(|error| {
                            Owner::storage_error(weft_storage::StoreError::from(error))
                        })?;
                }
                Ok(())
            })
        })
        .await?;
    Ok(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn space() -> ItemSpaceKey {
        ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "sync-unit".into(),
        }
    }

    fn v(entries: &[(u64, u32)]) -> ItemVersion {
        entries
            .iter()
            .map(|&(peer_id, counter)| ItemPeerVersion { peer_id, counter })
            .collect()
    }

    #[test]
    fn space_version_limits_apply_per_writer_class_after_sorting() {
        let schema = 1_u64 << 63;
        let mut full: ItemVersion = (1..=1024)
            .chain(schema..schema + 1024)
            .map(|peer_id| ItemPeerVersion {
                peer_id,
                counter: 1,
            })
            .collect();
        validate_version(&full).unwrap();
        let expected = full.clone();
        full.reverse();
        assert!(validate_version(&full).is_err());
        assert_eq!(canonicalize_version(full).unwrap(), expected);
        assert!(canonicalize_version(vec![]).unwrap().is_empty());

        for first in [1, schema] {
            let excess = (first..=first + 1024)
                .map(|peer_id| ItemPeerVersion {
                    peer_id,
                    counter: 1,
                })
                .collect();
            assert!(canonicalize_version(excess).is_err());
        }
        for invalid in [(schema, 2), (u64::MAX, 1), (1, 0), (1, i32::MAX as u32 + 1)] {
            assert!(validate_version(&v(&[invalid])).is_err());
            assert!(canonicalize_version(v(&[invalid])).is_err());
        }
    }

    fn state(
        epoch: &str,
        peer_id: u64,
        head: u64,
        change_head: u64,
        pending: u32,
        applied: &[(u64, u32)],
    ) -> ItemSpaceState {
        ItemSpaceState {
            key: space(),
            epoch: epoch.into(),
            peer_id,
            head,
            change_head,
            applied_version: v(applied),
            pending,
            item_count: 10,
            edge_count: 5,
        }
    }

    const LOCAL_EPOCH: &str = "11111111-1111-4111-8111-111111111111";
    const REMOTE_EPOCH_1: &str = "22222222-2222-4222-8222-222222222222";
    const REMOTE_EPOCH_2: &str = "33333333-3333-4333-8333-333333333333";

    #[test]
    fn counter_example_equal_scalar_heads_with_diverged_writer_vectors_never_converges() {
        let mut tracker = ConvergenceTracker::new(space(), None).unwrap();

        // Both ends have identical scalar head=10, change_head=10, pending=0,
        // but diverged writer version vectors.
        let local = state(LOCAL_EPOCH, 1, 10, 10, 0, &[(1, 7), (2, 3)]);
        let remote = state(REMOTE_EPOCH_1, 2, 10, 10, 0, &[(1, 5), (2, 5)]);
        let decision = tracker
            .evaluate(&ConvergenceObservation {
                local,
                remote: remote.clone(),
                route_generation: 1,
            })
            .unwrap();
        let ConvergenceDecision::InProgress(progress) = decision else {
            panic!("diverged writer vectors must never report converged");
        };
        assert!(!progress.covers_target);
        assert_eq!(progress.missing_operations, 2);

        // Even with completely disjoint single writers of equal count, must not converge.
        let disjoint_local = state(LOCAL_EPOCH, 1, 10, 10, 0, &[(1, 10)]);
        let disjoint_remote = state(REMOTE_EPOCH_1, 2, 10, 10, 0, &[(2, 10)]);
        let mut disjoint_tracker = ConvergenceTracker::new(space(), None).unwrap();
        let decision = disjoint_tracker
            .evaluate(&ConvergenceObservation {
                local: disjoint_local,
                remote: disjoint_remote,
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(
            decision,
            ConvergenceDecision::InProgress(ConvergenceProgress {
                covers_target: false,
                missing_operations: 10,
                ..
            })
        ));

        // Once local applies writer 2's missing operations (4 and 5), remote's target also
        // contains local's writer 1 (counter=5), so tracker requires a shared witness first.
        let caught_up_local = state(LOCAL_EPOCH, 1, 12, 12, 0, &[(1, 7), (2, 5)]);
        let decision = tracker
            .evaluate(&ConvergenceObservation {
                local: caught_up_local.clone(),
                remote: remote.clone(),
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(
            decision,
            ConvergenceDecision::NeedsWriterWitness {
                peer_id: 1,
                counter: 5,
                ..
            }
        ));

        // After the shared manifest witness for (1, 5) is confirmed, convergence succeeds.
        tracker.record_verified_local_writer(1, 5);
        let decision = tracker
            .evaluate(&ConvergenceObservation {
                local: caught_up_local,
                remote,
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(
            decision,
            ConvergenceDecision::Converged(ConvergenceProgress {
                covers_target: true,
                missing_operations: 0,
                local_pending: 0,
                ..
            })
        ));
    }

    #[test]
    fn counter_example_prefetch_or_remote_frontier_pending_blocks_convergence() {
        let frozen = FrozenTarget {
            epoch: Some(REMOTE_EPOCH_1.into()),
            applied_version: v(&[(2, 5)]),
        };
        let mut tracker = ConvergenceTracker::new(space(), Some(frozen)).unwrap();
        let remote = state(REMOTE_EPOCH_1, 2, 7, 7, 0, &[(2, 7)]);

        let prefetched_local = state(LOCAL_EPOCH, 1, 7, 5, 2, &[(2, 5)]);
        let decision = tracker
            .evaluate(&ConvergenceObservation {
                local: prefetched_local,
                remote: remote.clone(),
                route_generation: 1,
            })
            .unwrap();
        let ConvergenceDecision::InProgress(progress) = decision else {
            panic!("local pending > 0 must block convergence even when frozen target is covered");
        };
        assert!(progress.covers_target);
        assert!(!progress.local_fully_applied);
        assert_eq!(progress.local_pending, 2);

        let settled_local = state(LOCAL_EPOCH, 1, 7, 7, 0, &[(2, 7)]);
        let decision = tracker
            .evaluate(&ConvergenceObservation {
                local: settled_local,
                remote,
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(decision, ConvergenceDecision::Converged(_)));

        let mut live_tracker = ConvergenceTracker::new(space(), None).unwrap();
        let local_same = state(LOCAL_EPOCH, 1, 5, 5, 0, &[(2, 5)]);
        let remote_pending = state(REMOTE_EPOCH_1, 2, 8, 5, 3, &[(2, 5)]);
        let decision = live_tracker
            .evaluate(&ConvergenceObservation {
                local: local_same,
                remote: remote_pending,
                route_generation: 1,
            })
            .unwrap();
        let ConvergenceDecision::InProgress(progress) = decision else {
            panic!("remote pending > 0 in live mode must block convergence");
        };
        assert!(!progress.remote_fully_applied);
        assert_eq!(progress.remote_pending, 3);

        let decision = live_tracker
            .evaluate(&ConvergenceObservation {
                local: state(LOCAL_EPOCH, 1, 8, 8, 0, &[(2, 8)]),
                remote: state(REMOTE_EPOCH_1, 2, 8, 8, 0, &[(2, 8)]),
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(decision, ConvergenceDecision::Converged(_)));
    }

    #[test]
    fn counter_example_reconnect_with_changed_remote_epoch_fails_loudly() {
        let mut tracker = ConvergenceTracker::new(space(), None).unwrap();
        let first = tracker
            .evaluate(&ConvergenceObservation {
                local: state(LOCAL_EPOCH, 1, 2, 2, 0, &[(2, 2)]),
                remote: state(REMOTE_EPOCH_1, 2, 5, 5, 0, &[(2, 5)]),
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(first, ConvergenceDecision::InProgress(_)));

        let err = tracker
            .evaluate(&ConvergenceObservation {
                local: state(LOCAL_EPOCH, 1, 2, 2, 0, &[(2, 2)]),
                remote: state(REMOTE_EPOCH_2, 2, 0, 0, 0, &[]),
                route_generation: 2,
            })
            .unwrap_err();
        assert_eq!(
            err,
            SyncError::RemoteEpochChanged {
                expected: REMOTE_EPOCH_1.into(),
                observed: REMOTE_EPOCH_2.into(),
                route_generation: 2,
            }
        );

        let mut pinned = ConvergenceTracker::new(
            space(),
            Some(FrozenTarget {
                epoch: Some(REMOTE_EPOCH_1.into()),
                applied_version: v(&[(2, 2)]),
            }),
        )
        .unwrap();
        let err = pinned
            .check_preflight(
                &state(LOCAL_EPOCH, 1, 2, 2, 0, &[(2, 2)]),
                &state(REMOTE_EPOCH_2, 2, 2, 2, 0, &[(2, 2)]),
                1,
            )
            .unwrap_err();
        assert!(matches!(err, SyncError::RemoteEpochChanged { .. }));
    }

    #[test]
    fn writer_id_collision_is_rejected_before_trusting_vector_coverage() {
        // Case A: Local and remote DBs share the same writer peer_id=42 despite distinct epochs.
        let mut tracker = ConvergenceTracker::new(space(), None).unwrap();
        let local = state(LOCAL_EPOCH, 42, 5, 5, 0, &[(42, 5)]);
        let remote = state(REMOTE_EPOCH_1, 42, 5, 5, 0, &[(42, 5)]);
        assert_eq!(
            tracker.check_preflight(&local, &remote, 1),
            Err(SyncError::WriterIdCollision { peer_id: 42 })
        );
        assert_eq!(
            tracker.evaluate(&ConvergenceObservation {
                local: local.clone(),
                remote,
                route_generation: 1,
            }),
            Err(SyncError::WriterIdCollision { peer_id: 42 })
        );

        // Case B: Cloned database epoch collision (same epoch UUID on both ends).
        let mut epoch_tracker = ConvergenceTracker::new(space(), None).unwrap();
        let same_epoch_remote = state(LOCAL_EPOCH, 99, 5, 5, 0, &[(99, 5)]);
        assert_eq!(
            epoch_tracker.check_preflight(&local, &same_epoch_remote, 1),
            Err(SyncError::WriterIdCollision { peer_id: 42 })
        );

        // Case C: Local peer_id=42 appears inside remote's target vector (distinct remote peer_id=99)
        // without a verified shared manifest witness -> must NOT return Converged.
        let mut third_writer = ConvergenceTracker::new(space(), None).unwrap();
        let decision = third_writer
            .evaluate(&ConvergenceObservation {
                local,
                remote: state(REMOTE_EPOCH_1, 99, 5, 5, 0, &[(42, 5)]),
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(
            decision,
            ConvergenceDecision::NeedsWriterWitness {
                peer_id: 42,
                counter: 5,
                ..
            }
        ));
    }

    #[test]
    fn verify_drained_local_rejects_post_drain_pending_or_uncovered_state() {
        let target = v(&[(2, 5)]);
        let mut tracker = ConvergenceTracker::new(
            space(),
            Some(FrozenTarget {
                epoch: Some(REMOTE_EPOCH_1.into()),
                applied_version: target.clone(),
            }),
        )
        .unwrap();

        let converged = tracker
            .evaluate(&ConvergenceObservation {
                local: state(LOCAL_EPOCH, 1, 5, 5, 0, &[(2, 5)]),
                remote: state(REMOTE_EPOCH_1, 2, 5, 5, 0, &[(2, 5)]),
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(converged, ConvergenceDecision::Converged(_)));

        // Clean drained state passes.
        assert!(
            tracker
                .verify_drained_local(&state(LOCAL_EPOCH, 1, 5, 5, 0, &[(2, 5)]), &target)
                .is_ok()
        );

        // Post-drain pending > 0 (e.g., manifest arrived just before session close) MUST fail.
        assert_eq!(
            tracker.verify_drained_local(&state(LOCAL_EPOCH, 1, 6, 5, 1, &[(2, 5)]), &target),
            Err(SyncError::PostDrainNotConverged {
                local_pending: 1,
                missing_operations: 0,
            })
        );

        // Post-drain change_head < head MUST fail even if pending were 0.
        assert_eq!(
            tracker.verify_drained_local(&state(LOCAL_EPOCH, 1, 6, 5, 0, &[(2, 5)]), &target),
            Err(SyncError::PostDrainNotConverged {
                local_pending: 0,
                missing_operations: 0,
            })
        );

        // Post-drain local epoch drift MUST fail.
        assert_eq!(
            tracker.verify_drained_local(&state(REMOTE_EPOCH_2, 1, 5, 5, 0, &[(2, 5)]), &target),
            Err(SyncError::LocalEpochChanged)
        );
    }

    #[test]
    fn parse_target_json_accepts_minimal_and_full_space_state_and_rejects_pending_or_duplicates() {
        let minimal = serde_json::json!({
            "epoch": REMOTE_EPOCH_1,
            "applied_version": [
                {"peer_id": 20, "counter": 4},
                {"peer_id": 10, "counter": 2}
            ]
        });
        let parsed = parse_target_json(&serde_json::to_vec(&minimal).unwrap(), &space()).unwrap();
        assert_eq!(parsed.epoch.as_deref(), Some(REMOTE_EPOCH_1));
        assert_eq!(parsed.applied_version, v(&[(10, 2), (20, 4)]));

        let full = state(REMOTE_EPOCH_1, 2, 5, 5, 0, &[(2, 5)]);
        let parsed_full = parse_target_json(&serde_json::to_vec(&full).unwrap(), &space()).unwrap();
        assert_eq!(parsed_full.epoch.as_deref(), Some(REMOTE_EPOCH_1));
        assert_eq!(parsed_full.applied_version, v(&[(2, 5)]));

        let pending_snapshot = state(REMOTE_EPOCH_1, 2, 6, 5, 1, &[(2, 5)]);
        assert_eq!(
            parse_target_json(&serde_json::to_vec(&pending_snapshot).unwrap(), &space()),
            Err(SyncError::InvalidTargetVersion)
        );

        let duplicate_writer = serde_json::json!({
            "applied_version": [
                {"peer_id": 10, "counter": 2},
                {"peer_id": 10, "counter": 3}
            ]
        });
        assert_eq!(
            parse_target_json(&serde_json::to_vec(&duplicate_writer).unwrap(), &space()),
            Err(SyncError::InvalidTargetVersion)
        );

        let wrong_space = serde_json::json!({
            "key": {"app_id": "trove", "workspace_id": "other"},
            "applied_version": [{"peer_id": 1, "counter": 1}]
        });
        assert_eq!(
            parse_target_json(&serde_json::to_vec(&wrong_space).unwrap(), &space()),
            Err(SyncError::InvalidTargetVersion)
        );
    }

    #[test]
    fn body_is_ready_requires_selected_ready_zero_pending_distinct_peers_and_vector_coverage() {
        let key = ItemBodyKey {
            space: space(),
            item_id: "44444444-4444-4444-8444-444444444444".into(),
        };
        let remote = ItemBodyState {
            key: key.clone(),
            peer_id: Some(2),
            head: 3,
            applied_version: v(&[(2, 3)]),
            pending: 0,
            availability: ItemBodyAvailability::Ready,
            selected: false,
        };
        let mut local = ItemBodyState {
            key,
            peer_id: Some(1),
            head: 3,
            applied_version: v(&[(1, 3)]),
            pending: 0,
            availability: ItemBodyAvailability::Ready,
            selected: true,
        };
        assert!(!body_is_ready(&local, &remote));

        local.applied_version = v(&[(1, 3), (2, 3)]);
        local.pending = 1;
        assert!(!body_is_ready(&local, &remote));

        local.pending = 0;
        assert!(body_is_ready(&local, &remote));

        // Colliding body peer_id must not be accepted as ready.
        local.peer_id = Some(2);
        assert!(!body_is_ready(&local, &remote));

        local.peer_id = Some(1);
        local.selected = false;
        assert!(!body_is_ready(&local, &remote));
    }

    #[test]
    fn validate_route_and_peer_binding_rejects_workspace_and_app_id_mismatches() {
        let base_options = SyncInitOptions {
            workspace_id: "ws-expected".into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(50),
        };
        let valid_route = RouteConfig {
            scope: weft_core::peer::PeerScope {
                app_id: "trove".into(),
                workspace_id: "ws-expected".into(),
            },
            target_node_id: "node-1".into(),
            lan_pairing_id: "pair-1".into(),
            cloud: None,
            cached_lan_origins: Vec::new(),
        };
        let valid_peer = PairingRecord {
            id: "pair-1".into(),
            app_id: "trove".into(),
            workspace_id: "ws-expected".into(),
            base_url: "https://127.0.0.1:8443".into(),
            trusted_cert_pem: String::new(),
            bearer_token: "token-0123456789abcdef0123456789abcdef".into(),
            route: PairingRoute::Https,
            enabled: true,
        };
        assert!(validate_route_and_peer_binding(&base_options, &valid_route, &valid_peer).is_ok());

        // Route workspace differs from options.workspace_id -> rejected.
        let mut wrong_ws_route = valid_route.clone();
        wrong_ws_route.scope.workspace_id = "ws-other".into();
        let mut wrong_ws_peer = valid_peer.clone();
        wrong_ws_peer.workspace_id = "ws-other".into();
        assert!(matches!(
            validate_route_and_peer_binding(&base_options, &wrong_ws_route, &wrong_ws_peer),
            Err(SyncError::InvalidInput(_))
        ));

        // Route app_id != "trove" -> rejected.
        let mut wrong_app_route = valid_route.clone();
        wrong_app_route.scope.app_id = "other-app".into();
        let mut wrong_app_peer = valid_peer.clone();
        wrong_app_peer.app_id = "other-app".into();
        assert!(matches!(
            validate_route_and_peer_binding(&base_options, &wrong_app_route, &wrong_app_peer),
            Err(SyncError::InvalidInput(_))
        ));

        // Disabled peer or mismatched pairing id -> rejected.
        let mut wrong_pair = valid_peer.clone();
        wrong_pair.id = "other-pair".into();
        assert!(matches!(
            validate_route_and_peer_binding(&base_options, &valid_route, &wrong_pair),
            Err(SyncError::InvalidInput(_))
        ));
        let mut disabled_peer = valid_peer;
        disabled_peer.enabled = false;
        assert!(matches!(
            validate_route_and_peer_binding(&base_options, &valid_route, &disabled_peer),
            Err(SyncError::InvalidInput(_))
        ));
    }

    #[test]
    fn fully_applied_requires_applied_vector_sum_to_equal_head() {
        let mut inconsistent = state(LOCAL_EPOCH, 1, 5, 5, 0, &[(2, 4)]);
        assert!(!fully_applied(&inconsistent));
        inconsistent.applied_version = v(&[(2, 5)]);
        assert!(fully_applied(&inconsistent));
    }

    #[test]
    fn convergence_tracker_resumes_from_partial_prefix_after_interruption_and_validates_poll_bounds()
     {
        // Validate default 5000ms poll interval and boundary clamping.
        let mut opts = SyncInitOptions {
            workspace_id: "sync-unit".into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(60),
            poll_interval: Duration::from_millis(DEFAULT_POLL_INTERVAL_MS),
        };
        assert_eq!(DEFAULT_POLL_INTERVAL_MS, 5_000);
        assert!(opts.validate().is_ok());

        opts.poll_interval = Duration::from_millis(MIN_POLL_INTERVAL_MS - 1);
        assert!(matches!(opts.validate(), Err(SyncError::InvalidInput(_))));
        opts.poll_interval = Duration::from_millis(MAX_POLL_INTERVAL_MS + 1);
        assert!(matches!(opts.validate(), Err(SyncError::InvalidInput(_))));

        // Simulate restart after interruption with local already holding a partial prefix (2, 3)
        // of remote's (2, 10).
        let remote = state(REMOTE_EPOCH_1, 2, 10, 10, 0, &[(2, 10)]);
        let mut resumed = ConvergenceTracker::new(
            space(),
            Some(FrozenTarget {
                epoch: Some(REMOTE_EPOCH_1.into()),
                applied_version: v(&[(2, 10)]),
            }),
        )
        .unwrap();

        let partial = state(LOCAL_EPOCH, 1, 3, 3, 0, &[(2, 3)]);
        resumed.check_preflight(&partial, &remote, 1).unwrap();
        let step1 = resumed
            .evaluate(&ConvergenceObservation {
                local: partial,
                remote: remote.clone(),
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(
            step1,
            ConvergenceDecision::InProgress(ConvergenceProgress {
                local_head: 3,
                local_applied_ops: 3,
                missing_operations: 7,
                covers_target: false,
                ..
            })
        ));

        // Any regression below the resumed cursor fails loudly.
        let regressed = resumed
            .evaluate(&ConvergenceObservation {
                local: state(LOCAL_EPOCH, 1, 2, 2, 0, &[(2, 2)]),
                remote: remote.clone(),
                route_generation: 1,
            })
            .unwrap_err();
        assert_eq!(regressed, SyncError::LocalJournalRegressed);

        // Advancing from resumed cursor (2, 3) -> (2, 7) -> (2, 10) converges cleanly.
        let step2 = resumed
            .evaluate(&ConvergenceObservation {
                local: state(LOCAL_EPOCH, 1, 7, 7, 0, &[(2, 7)]),
                remote: remote.clone(),
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(
            step2,
            ConvergenceDecision::InProgress(ConvergenceProgress {
                missing_operations: 3,
                ..
            })
        ));

        let final_local = state(LOCAL_EPOCH, 1, 10, 10, 0, &[(2, 10)]);
        let step3 = resumed
            .evaluate(&ConvergenceObservation {
                local: final_local.clone(),
                remote,
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(
            step3,
            ConvergenceDecision::Converged(ConvergenceProgress {
                local_head: 10,
                missing_operations: 0,
                local_pending: 0,
                ..
            })
        ));
        assert!(
            resumed
                .verify_drained_local(&final_local, &v(&[(2, 10)]))
                .is_ok()
        );
    }
}
