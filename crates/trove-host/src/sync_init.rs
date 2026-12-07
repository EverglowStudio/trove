//! Standalone vector-version initial synchronization for a Trove library replica.
//!
//! Convergence is decided strictly by writer version-vector prefix coverage
//! (`applied_version`) and `pending == 0`, with remote database epoch continuity
//! enforced across reconnects. Scalar `head`/`change_head` equality is never
//! treated as proof of convergence.
use crate::{
    Error, Result, TroveHost,
    progress::{ProgressEmitter, ProgressUpdate},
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
    ErrorCode,
    items::{
        DIRECTORY_TYPE, GetItem, ItemBodyAvailability, ItemBodyKey, ItemBodyState, ItemContentKind,
        ItemFilter, ItemPeerVersion, ItemQuery, ItemQueryScope, ItemSpaceKey, ItemSpaceState,
        ItemVersion, ListItemBodies, MAX_ITEM_BODY_HEADS, MAX_SPACE_PEERS, QueryItems,
        ReadItemBodyStates, SelectItemBody,
    },
    peer::{RouteConfig, RouteError, RouteLease, RoutePhase, RouteSession},
    service::Owner,
};
use weft_storage::pairings::PairingRecord;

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

/// Return `true` iff a selected local body has fully applied and covers the remote body version.
pub fn body_is_ready(local: &ItemBodyState, remote: &ItemBodyState) -> bool {
    local.selected
        && local.availability == ItemBodyAvailability::Ready
        && local.pending == 0
        && remote.availability == ItemBodyAvailability::Ready
        && remote.pending == 0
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
    Converged(ConvergenceProgress),
}

/// Deterministic state machine tracking vector-version coverage, `pending == 0`,
/// and remote/local database epoch continuity across reconnects.
#[derive(Clone, Debug)]
pub struct ConvergenceTracker {
    space: ItemSpaceKey,
    frozen_target: Option<FrozenTarget>,
    expected_remote_epoch: Option<String>,
    expected_remote_peer_id: Option<u64>,
    expected_local_identity: Option<(String, u64)>,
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
            last_local_head: 0,
            last_local_change_head: 0,
            last_remote_head: 0,
            last_remote_change_head: 0,
        })
    }

    pub fn expected_remote_epoch(&self) -> Option<&str> {
        self.expected_remote_epoch.as_deref()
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
        validate_space_state(&self.space, &obs.local)?;
        if let Some((expected_epoch, expected_peer)) = &self.expected_local_identity {
            if obs.local.epoch != *expected_epoch || obs.local.peer_id != *expected_peer {
                return Err(SyncError::LocalEpochChanged);
            }
        } else {
            self.expected_local_identity = Some((obs.local.epoch.clone(), obs.local.peer_id));
        }
        if obs.local.head < self.last_local_head
            || obs.local.change_head < self.last_local_change_head
        {
            return Err(SyncError::LocalJournalRegressed);
        }
        self.last_local_head = obs.local.head;
        self.last_local_change_head = obs.local.change_head;

        self.check_remote_continuity(&obs.remote, obs.route_generation)?;

        let target_version = match &self.frozen_target {
            Some(target) => target.applied_version.clone(),
            None => obs.remote.applied_version.clone(),
        };
        let covers_target = version_covers(&obs.local.applied_version, &target_version);
        let missing = missing_operations(&obs.local.applied_version, &target_version);
        let local_fully_applied = obs.local.pending == 0 && obs.local.change_head == obs.local.head;
        let remote_fully_applied =
            obs.remote.pending == 0 && obs.remote.change_head == obs.remote.head;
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
            target_version,
        };
        if covers_target && local_fully_applied && remote_ready {
            Ok(ConvergenceDecision::Converged(progress))
        } else {
            Ok(ConvergenceDecision::InProgress(progress))
        }
    }
}

/// Options controlling standalone initial sync, verification, and timeouts.
#[derive(Clone, Debug)]
pub struct SyncInitOptions {
    pub workspace_id: String,
    pub frozen_target: Option<FrozenTarget>,
    pub root_item_id: Option<String>,
    pub saved_view_ids: Vec<String>,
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
        for id in &self.saved_view_ids {
            if !is_canonical_uuid(id) {
                return Err(SyncError::InvalidInput(
                    "--saved-view requires a canonical UUID",
                ));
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
        if self.poll_interval < Duration::from_millis(10)
            || self.poll_interval > Duration::from_secs(5)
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
pub struct VerifiedSavedView {
    pub item_id: String,
    pub view_id: String,
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedViewsCheckReport {
    pub checked: bool,
    pub ready: bool,
    pub expected_count: usize,
    pub verified_count: usize,
    pub total_discovered: usize,
    pub missing_ids: Vec<String>,
    pub views: Vec<VerifiedSavedView>,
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
    pub saved_views: SavedViewsCheckReport,
    pub work_bodies: WorkBodiesCheckReport,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyzeReport {
    pub executed: bool,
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
    pub analyze: AnalyzeReport,
    pub session_drained: bool,
    pub search_warmup_deferred: bool,
    pub elapsed_ms: u64,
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

/// Execute standalone initial sync against the single explicitly bound candidate peer.
///
/// Always drains the `RouteSession` before returning, executes SQLite `ANALYZE` after
/// sync & verification succeed, and leaves background search warmup to the resident daemon.
pub async fn run_sync_init(
    host: &TroveHost,
    route: RouteConfig,
    peer: PairingRecord,
    options: SyncInitOptions,
    progress: Option<&ProgressEmitter>,
    cancel: CancellationToken,
) -> Result<SyncInitReport> {
    options.validate()?;
    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + options.timeout;
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: options.workspace_id.clone(),
    };
    let owner = host.files().owner();
    let mut tracker = ConvergenceTracker::new(space.clone(), options.frozen_target.clone())?;

    if let Some(emitter) = progress {
        emitter.emit(ProgressUpdate {
            phase: "connecting",
            view: None,
            items_done: 0,
            pages_done: 0,
            pending: 0,
            cursor: "gen=0",
        })?;
    }

    let session = RouteSession::open_fixed_with_item_sync(&owner, route, peer)
        .await
        .map_err(|error| Error::from(SyncError::Route(error)))?;

    let outcome = async {
        let converged = wait_for_convergence(
            host,
            &owner,
            &session,
            &space,
            &mut tracker,
            options.poll_interval,
            deadline,
            progress,
            &cancel,
        )
        .await?;

        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "verifying_root",
                view: None,
                items_done: converged.local_applied_ops,
                pages_done: converged.local_change_head,
                pending: converged.local_pending,
                cursor: &format!(
                    "gen={}:head={}:chg={}",
                    converged.route_generation, converged.local_head, converged.local_change_head
                ),
            })?;
        }
        let root_check = verify_root(&owner, &space, options.root_item_id.as_deref()).await?;

        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "verifying_saved_views",
                view: None,
                items_done: converged.local_applied_ops,
                pages_done: converged.local_change_head,
                pending: converged.local_pending,
                cursor: &format!(
                    "gen={}:views_expected={}",
                    converged.route_generation,
                    options.saved_view_ids.len()
                ),
            })?;
        }
        let saved_views_check =
            verify_saved_views(&owner, &options.workspace_id, &options.saved_view_ids).await?;

        let work_bodies_check = sync_and_verify_work_bodies(
            host,
            &owner,
            &session,
            &space,
            &mut tracker,
            &options,
            deadline,
            progress,
            &cancel,
        )
        .await?;

        let final_remote_epoch = tracker
            .expected_remote_epoch()
            .ok_or(Error::from(SyncError::InvalidSpaceState))?
            .to_owned();
        let final_remote_peer_id = tracker
            .expected_remote_peer_id
            .ok_or(Error::from(SyncError::InvalidSpaceState))?;

        Ok::<_, Error>((
            converged,
            final_remote_epoch,
            final_remote_peer_id,
            VerificationReport {
                root: root_check,
                saved_views: saved_views_check,
                work_bodies: work_bodies_check,
            },
        ))
    }
    .await;

    if let Some(emitter) = progress {
        emitter.emit_best_effort(ProgressUpdate {
            phase: "draining",
            view: None,
            items_done: outcome.as_ref().map_or(0, |(c, ..)| c.local_applied_ops),
            pages_done: outcome.as_ref().map_or(0, |(c, ..)| c.local_change_head),
            pending: outcome.as_ref().map_or(0, |(c, ..)| c.local_pending),
            cursor: "draining_session",
        });
    }

    let drain_result = session
        .close()
        .await
        .map_err(|error| Error::from(SyncError::Route(error)));
    let (converged, remote_epoch, remote_peer_id, checks) =
        match Error::combine(outcome, drain_result) {
            Ok(values) => values,
            Err(error) => {
                if let Some(emitter) = progress {
                    emitter.emit_best_effort(ProgressUpdate {
                        phase: "failed",
                        view: None,
                        items_done: 0,
                        pages_done: 0,
                        pending: 0,
                        cursor: "sync_failed",
                    });
                }
                return Err(error);
            }
        };

    // Read the settled local space state after the sync session has fully drained.
    let final_local = owner.item_state(space.clone()).await?;

    if !checks.root.ready {
        if let Some(emitter) = progress {
            emitter.emit_best_effort(ProgressUpdate {
                phase: "failed",
                view: None,
                items_done: converged.local_applied_ops,
                pages_done: converged.local_change_head,
                pending: final_local.pending,
                cursor: "root_check_failed",
            });
        }
        return Err(Error::from(SyncError::VerificationFailed(
            "root item check failed",
        )));
    }
    if !checks.saved_views.ready {
        if let Some(emitter) = progress {
            emitter.emit_best_effort(ProgressUpdate {
                phase: "failed",
                view: None,
                items_done: converged.local_applied_ops,
                pages_done: converged.local_change_head,
                pending: final_local.pending,
                cursor: "saved_views_check_failed",
            });
        }
        return Err(Error::from(SyncError::VerificationFailed(
            "saved_view check failed",
        )));
    }
    if !checks.work_bodies.ready {
        if let Some(emitter) = progress {
            emitter.emit_best_effort(ProgressUpdate {
                phase: "failed",
                view: None,
                items_done: converged.local_applied_ops,
                pages_done: converged.local_change_head,
                pending: final_local.pending,
                cursor: "work_bodies_check_failed",
            });
        }
        return Err(Error::from(SyncError::VerificationFailed(
            "work_body readiness check failed",
        )));
    }

    if let Some(emitter) = progress {
        emitter.emit(ProgressUpdate {
            phase: "analyzing",
            view: None,
            items_done: converged.local_applied_ops,
            pages_done: converged.local_change_head,
            pending: final_local.pending,
            cursor: &format!(
                "gen={}:head={}:chg={}",
                converged.route_generation, final_local.head, final_local.change_head
            ),
        })?;
    }
    let analyze_ms = run_sqlite_analyze(&owner).await?;

    if let Some(emitter) = progress {
        emitter.emit(ProgressUpdate {
            phase: "ready",
            view: None,
            items_done: version_total(&final_local.applied_version),
            pages_done: final_local.change_head,
            pending: final_local.pending,
            cursor: &format!(
                "gen={}:head={}:chg={}:miss=0:writers={}",
                converged.route_generation,
                final_local.head,
                final_local.change_head,
                final_local.applied_version.len()
            ),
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
        analyze: AnalyzeReport {
            executed: true,
            elapsed_ms: analyze_ms,
        },
        session_drained: true,
        search_warmup_deferred: true,
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    })
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_convergence(
    host: &TroveHost,
    owner: &Arc<Owner>,
    session: &RouteSession,
    space: &ItemSpaceKey,
    tracker: &mut ConvergenceTracker,
    poll_interval: Duration,
    deadline: tokio::time::Instant,
    progress: Option<&ProgressEmitter>,
    cancel: &CancellationToken,
) -> Result<ConvergenceProgress> {
    let mut changes = owner.changes();
    let mut route_watch = session.watch();
    let mut last_missing = 0u64;
    let mut last_pending = 0u32;

    loop {
        if cancel.is_cancelled() {
            return Err(Error::from(SyncError::Cancelled));
        }
        check_route_terminal(session).map_err(Error::from)?;
        changes.borrow_and_update().clone()?;

        if let Some(lease) = session.current() {
            match fetch_remote_state(&lease, space).await {
                Ok(remote) => {
                    let local = owner.item_state(space.clone()).await?;
                    let decision = tracker
                        .evaluate(&ConvergenceObservation {
                            local,
                            remote,
                            route_generation: lease.generation,
                        })
                        .map_err(Error::from)?;
                    match decision {
                        ConvergenceDecision::Converged(summary) => {
                            if let Some(emitter) = progress {
                                emitter.emit(ProgressUpdate {
                                    phase: "syncing",
                                    view: None,
                                    items_done: summary.local_applied_ops,
                                    pages_done: summary.local_change_head,
                                    pending: summary.local_pending,
                                    cursor: &format!(
                                        "gen={}:head={}:chg={}:miss=0:writers={}",
                                        summary.route_generation,
                                        summary.local_head,
                                        summary.local_change_head,
                                        summary.target_version.len()
                                    ),
                                })?;
                            }
                            return Ok(summary);
                        }
                        ConvergenceDecision::InProgress(summary) => {
                            last_missing = summary.missing_operations;
                            last_pending = summary.local_pending;
                            if let Some(emitter) = progress {
                                emitter.emit(ProgressUpdate {
                                    phase: "syncing",
                                    view: None,
                                    items_done: summary.local_applied_ops,
                                    pages_done: summary.local_change_head,
                                    pending: summary.local_pending,
                                    cursor: &format!(
                                        "gen={}:head={}:chg={}:miss={}:writers={}",
                                        summary.route_generation,
                                        summary.local_head,
                                        summary.local_change_head,
                                        summary.missing_operations,
                                        summary.target_version.len()
                                    ),
                                })?;
                            }
                        }
                    }
                }
                Err(error) => {
                    report_transient_or_fatal(session, &lease, &error)?;
                }
            }
        } else {
            let local = owner.item_state(space.clone()).await?;
            last_pending = local.pending;
            if let Some(emitter) = progress {
                let phase = match session.status().phase {
                    RoutePhase::Reconnecting => "reconnecting",
                    _ => "connecting",
                };
                emitter.emit(ProgressUpdate {
                    phase,
                    view: None,
                    items_done: version_total(&local.applied_version),
                    pages_done: local.change_head,
                    pending: local.pending,
                    cursor: &format!(
                        "gen={}:head={}:chg={}",
                        session.status().generation,
                        local.head,
                        local.change_head
                    ),
                })?;
            }
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::from(SyncError::DeadlineExceeded {
                phase: "syncing",
                missing_operations: last_missing,
                local_pending: last_pending,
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
                if status.is_none() {
                    check_route_terminal(session).map_err(Error::from)?;
                }
            }
        }
    }
}

async fn fetch_remote_state(
    lease: &RouteLease,
    space: &ItemSpaceKey,
) -> std::result::Result<ItemSpaceState, weft_core::ConnectError> {
    lease.client().item_state(space.clone()).await
}

fn report_transient_or_fatal(
    session: &RouteSession,
    lease: &RouteLease,
    error: &weft_core::ConnectError,
) -> Result<()> {
    let mapped = match error.code {
        ErrorCode::Unauthenticated => RouteError::Unauthenticated,
        ErrorCode::PermissionDenied => RouteError::ScopeMismatch,
        ErrorCode::DeadlineExceeded => RouteError::Timeout,
        _ => RouteError::Unavailable,
    };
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

async fn verify_saved_views(
    owner: &Arc<Owner>,
    workspace_id: &str,
    expected_ids: &[String],
) -> Result<SavedViewsCheckReport> {
    let library = Library::local(owner.clone(), workspace_id);
    let saved_views = library.saved_views();

    // Retry briefly if a concurrent replication batch advances change_head mid-page.
    let discovered = {
        let mut attempt = 0u8;
        loop {
            match list_all_saved_views(&saved_views).await {
                Ok(list) => break list,
                Err(error) if error.code == ErrorCode::Aborted && attempt < 3 => {
                    attempt += 1;
                }
                Err(error) => return Err(error.into()),
            }
        }
    };

    let by_id: BTreeMap<String, VerifiedSavedView> = discovered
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
            match saved_views.get((*id).to_owned()).await {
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
    Ok(SavedViewsCheckReport {
        checked: true,
        ready: missing_ids.is_empty(),
        expected_count: unique_expected.len(),
        verified_count,
        total_discovered,
        missing_ids,
        views: by_id.into_values().collect(),
    })
}

async fn list_all_saved_views(
    saved_views: &trove_core::library::views::saved::SavedViews<'_>,
) -> std::result::Result<Vec<VerifiedSavedView>, weft_core::ConnectError> {
    let mut after = String::new();
    let mut out = Vec::new();
    loop {
        let page = saved_views.list(after.clone(), 128).await?;
        for view in page.entries {
            out.push(VerifiedSavedView {
                item_id: view.item_id,
                view_id: view.definition.identity.id,
                enabled: view.enabled,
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
    deadline: tokio::time::Instant,
    progress: Option<&ProgressEmitter>,
    cancel: &CancellationToken,
) -> Result<WorkBodiesCheckReport> {
    let mut target_ids: BTreeSet<String> = BTreeSet::new();
    let mut missing_ids: Vec<String> = Vec::new();

    for id in &options.work_body_ids {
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
                    && item.summary.types.iter().any(|ty| ty == WORK_BODY_TYPE) =>
            {
                target_ids.insert(id.clone());
            }
            Ok(_) => missing_ids.push(id.clone()),
            Err(error) if error.code == ErrorCode::NotFound => missing_ids.push(id.clone()),
            Err(error) => return Err(error.into()),
        }
    }

    if options.select_all_work_bodies {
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
    }

    // Include any already-selected `trove:work_body` items on this local replica.
    {
        let mut after = String::new();
        loop {
            let page = owner
                .item_body_selected(ListItemBodies {
                    space: space.clone(),
                    after: after.clone(),
                    limit: 128,
                })
                .await?;
            for entry in page.entries {
                if target_ids.contains(&entry.key.item_id) {
                    continue;
                }
                match owner
                    .item_get(GetItem {
                        space: space.clone(),
                        item_id: entry.key.item_id.clone(),
                    })
                    .await
                {
                    Ok(item)
                        if item.summary.alive
                            && item.summary.kind == ItemContentKind::Text
                            && item.summary.types.iter().any(|ty| ty == WORK_BODY_TYPE) =>
                    {
                        target_ids.insert(entry.key.item_id);
                    }
                    Ok(_) => {}
                    Err(error) if error.code == ErrorCode::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            if !page.has_more {
                break;
            }
            after = page.through;
        }
    }

    if !missing_ids.is_empty() {
        return Ok(WorkBodiesCheckReport {
            checked: true,
            ready: false,
            selected_count: target_ids.len(),
            ready_count: 0,
            pending_ids: Vec::new(),
            missing_ids,
        });
    }

    if target_ids.is_empty() {
        return Ok(WorkBodiesCheckReport {
            checked: true,
            ready: true,
            selected_count: 0,
            ready_count: 0,
            pending_ids: Vec::new(),
            missing_ids: Vec::new(),
        });
    }

    for id in &target_ids {
        owner
            .item_body_select(SelectItemBody {
                key: ItemBodyKey {
                    space: space.clone(),
                    item_id: id.clone(),
                },
                selected: true,
            })
            .await?;
    }

    let ordered_ids: Vec<String> = target_ids.into_iter().collect();
    let mut changes = owner.changes();
    let mut route_watch = session.watch();

    loop {
        if cancel.is_cancelled() {
            return Err(Error::from(SyncError::Cancelled));
        }
        check_route_terminal(session).map_err(Error::from)?;
        changes.borrow_and_update().clone()?;

        let mut ready_count = 0usize;
        let mut pending_ids = Vec::new();
        let mut observed_remote = false;

        if let Some(lease) = session.current() {
            match fetch_remote_state(&lease, space).await {
                Ok(remote_space) => {
                    tracker
                        .check_remote_continuity(&remote_space, lease.generation)
                        .map_err(Error::from)?;
                    match check_body_batch_readiness(owner, &lease, space, &ordered_ids).await {
                        Ok((ready, pending)) => {
                            observed_remote = true;
                            ready_count = ready;
                            pending_ids = pending;
                        }
                        Err(error) => {
                            report_transient_or_fatal(session, &lease, &error)?;
                        }
                    }
                }
                Err(error) => {
                    report_transient_or_fatal(session, &lease, &error)?;
                }
            }
        }

        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "syncing_work_bodies",
                view: None,
                items_done: ready_count as u64,
                pages_done: ordered_ids.len() as u64,
                pending: u32::try_from(pending_ids.len()).unwrap_or(u32::MAX),
                cursor: &format!("bodies_ready={ready_count}/{}", ordered_ids.len()),
            })?;
        }

        if observed_remote && pending_ids.is_empty() {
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
                    pending_ids.push(id.clone());
                }
            }
            if pending_ids.is_empty() {
                return Ok(WorkBodiesCheckReport {
                    checked: true,
                    ready: true,
                    selected_count: ordered_ids.len(),
                    ready_count: ordered_ids.len(),
                    pending_ids: Vec::new(),
                    missing_ids: Vec::new(),
                });
            }
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::from(SyncError::DeadlineExceeded {
                phase: "syncing_work_bodies",
                missing_operations: 0,
                local_pending: 0,
                pending_work_bodies: if observed_remote {
                    pending_ids.len()
                } else {
                    ordered_ids.len()
                },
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
                if status.is_none() {
                    check_route_terminal(session).map_err(Error::from)?;
                }
            }
        }
    }
}

async fn check_body_batch_readiness(
    owner: &Arc<Owner>,
    lease: &RouteLease,
    space: &ItemSpaceKey,
    ids: &[String],
) -> std::result::Result<(usize, Vec<String>), weft_core::ConnectError> {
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
            return Err(weft_core::ConnectError::data_loss(
                "body state batch size mismatch",
            ));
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

        // Once local applies writer 2's missing operations (4 and 5), local covers remote
        // even though scalar heads now differ (12 vs 10).
        let caught_up_local = state(LOCAL_EPOCH, 1, 12, 12, 0, &[(1, 7), (2, 5)]);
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
        // Case A: Local has prefetched manifests ahead of applied (pending > 0, change_head < head),
        // even when local.head matches remote.head and even when an earlier frozen target is covered.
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

        // Once pending drains to 0 and change_head catches up to head, convergence succeeds.
        let settled_local = state(LOCAL_EPOCH, 1, 7, 7, 0, &[(2, 7)]);
        let decision = tracker
            .evaluate(&ConvergenceObservation {
                local: settled_local,
                remote,
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(decision, ConvergenceDecision::Converged(_)));

        // Case B: Live-frontier mode where remote itself has pending > 0 ahead of its applied_version.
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

        // After remote applies its pending ops and local catches up to the full vector:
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
        // Without frozen epoch: first connection latches REMOTE_EPOCH_1.
        let mut tracker = ConvergenceTracker::new(space(), None).unwrap();
        let first = tracker
            .evaluate(&ConvergenceObservation {
                local: state(LOCAL_EPOCH, 1, 2, 2, 0, &[(2, 2)]),
                remote: state(REMOTE_EPOCH_1, 2, 5, 5, 0, &[(2, 5)]),
                route_generation: 1,
            })
            .unwrap();
        assert!(matches!(first, ConvergenceDecision::InProgress(_)));

        // Reconnect on route_generation=2 returns a replaced DB with REMOTE_EPOCH_2,
        // whose applied_version looks empty/smaller (which would trivially be "covered"!).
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

        // With frozen target pinning REMOTE_EPOCH_1: even the first connection to REMOTE_EPOCH_2 fails.
        let mut pinned = ConvergenceTracker::new(
            space(),
            Some(FrozenTarget {
                epoch: Some(REMOTE_EPOCH_1.into()),
                applied_version: v(&[(2, 2)]),
            }),
        )
        .unwrap();
        let err = pinned
            .evaluate(&ConvergenceObservation {
                local: state(LOCAL_EPOCH, 1, 2, 2, 0, &[(2, 2)]),
                remote: state(REMOTE_EPOCH_2, 2, 2, 2, 0, &[(2, 2)]),
                route_generation: 1,
            })
            .unwrap_err();
        assert!(matches!(err, SyncError::RemoteEpochChanged { .. }));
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
    fn body_is_ready_requires_selected_ready_zero_pending_and_vector_coverage() {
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
        // Equal head=3 but diverged writer vectors -> not ready.
        assert!(!body_is_ready(&local, &remote));

        // Covering vector but pending > 0 -> not ready.
        local.applied_version = v(&[(1, 3), (2, 3)]);
        local.pending = 1;
        assert!(!body_is_ready(&local, &remote));

        // Pending drained, selected, Ready, covering vector -> ready.
        local.pending = 0;
        assert!(body_is_ready(&local, &remote));

        // Deselected -> not ready.
        local.selected = false;
        assert!(!body_is_ready(&local, &remote));
    }
}
