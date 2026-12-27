//! `ActionCenter` state machine: per-entity serialized commands, UUIDv7 idempotency,
//! disconnect/timeout reconciliation without blind retries, restart persistence,
//! and Work rating (`1..=5` stars, explicit `Clear`, historical value preservation, Undo).

use crate::error::{UiError, UiErrorCode};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Mutex,
};
use trove_core::library::{ItemVersion, catalog::projection::RatingPatch};

/// Injectable asynchronous persistence backend for unresolved UI commands surviving restart (P1-14).
///
/// Object-safe and portable across native (`Send`) and `wasm32-unknown-unknown` (`!Send`) targets
/// via `rust_runtime::BoxFuture` + `SendOutsideWasm`/`SyncOutsideWasm`.
pub trait CommandPersistenceStore:
    rust_runtime::SendOutsideWasm + rust_runtime::SyncOutsideWasm + 'static
{
    /// Load all unresolved commands saved before a prior exit or crash.
    fn load_unresolved(
        &self,
    ) -> rust_runtime::BoxFuture<'_, Result<Vec<PersistedPendingCommand>, UiError>>;

    /// Atomically replace the persisted set of unresolved commands.
    fn save_unresolved<'a>(
        &'a self,
        commands: &'a [PersistedPendingCommand],
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>>;
}

/// Portable in-memory `CommandPersistenceStore` used as default and in tests / `wasm32`.
#[derive(Debug, Default)]
pub struct InMemoryCommandStore {
    commands: Mutex<Vec<PersistedPendingCommand>>,
}

impl InMemoryCommandStore {
    pub fn new(initial: Vec<PersistedPendingCommand>) -> Self {
        Self {
            commands: Mutex::new(initial),
        }
    }

    pub fn snapshot(&self) -> Vec<PersistedPendingCommand> {
        self.commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

impl CommandPersistenceStore for InMemoryCommandStore {
    fn load_unresolved(
        &self,
    ) -> rust_runtime::BoxFuture<'_, Result<Vec<PersistedPendingCommand>, UiError>> {
        let result = Ok(self.snapshot());
        Box::pin(async move { result })
    }

    fn save_unresolved<'a>(
        &'a self,
        commands: &'a [PersistedPendingCommand],
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>> {
        {
            let mut guard = self.commands.lock().unwrap_or_else(|e| e.into_inner());
            *guard = commands.to_vec();
        }
        Box::pin(async { Ok(()) })
    }
}

/// Transitional native file-backed JSON `CommandPersistenceStore` using atomic temp-file replacement.
///
/// Scheduled for atomic deletion in Barrier B2; production paths use `SqliteJournalStoragePort`.
#[cfg(not(target_arch = "wasm32"))]
#[deprecated(
    note = "Transitional JSON file command store — scheduled for atomic deletion in Barrier B2; use SqliteJournalStoragePort instead"
)]
#[derive(Clone, Debug)]
pub struct JsonFileCommandStore {
    path: std::path::PathBuf,
}

#[cfg(not(target_arch = "wasm32"))]
#[allow(deprecated)]
impl JsonFileCommandStore {
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    fn load_unresolved_sync(&self) -> Result<Vec<PersistedPendingCommand>, UiError> {
        if !self.path.exists() {
            return Ok(Vec::new());
        }
        let bytes = std::fs::read(&self.path).map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("failed to read persisted commands: {err}"),
            )
        })?;
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        serde_json::from_slice(&bytes).map_err(|err| {
            UiError::invalid_argument(format!("invalid persisted commands JSON: {err}"))
        })
    }

    fn save_unresolved_sync(&self, commands: &[PersistedPendingCommand]) -> Result<(), UiError> {
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|err| {
                UiError::new(
                    UiErrorCode::Internal,
                    format!("failed to create command store directory: {err}"),
                )
            })?;
        }
        let payload = serde_json::to_vec_pretty(commands).map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("failed to serialize unresolved commands: {err}"),
            )
        })?;
        let file_name = self
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unresolved_commands.json");
        let tmp_path = self
            .path
            .with_file_name(format!(".{file_name}.{}.tmp", uuid::Uuid::now_v7()));
        std::fs::write(&tmp_path, payload).map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("failed to write temporary command store file: {err}"),
            )
        })?;
        std::fs::rename(&tmp_path, &self.path).map_err(|err| {
            let _ = std::fs::remove_file(&tmp_path);
            UiError::new(
                UiErrorCode::Internal,
                format!("failed to atomically replace persisted commands file: {err}"),
            )
        })?;
        Ok(())
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[allow(deprecated)]
impl CommandPersistenceStore for JsonFileCommandStore {
    fn load_unresolved(
        &self,
    ) -> rust_runtime::BoxFuture<'_, Result<Vec<PersistedPendingCommand>, UiError>> {
        Box::pin(async move { self.load_unresolved_sync() })
    }

    fn save_unresolved<'a>(
        &'a self,
        commands: &'a [PersistedPendingCommand],
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>> {
        Box::pin(async move { self.save_unresolved_sync(commands) })
    }
}

/// Execution category matching §03 & §06.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionCategory {
    ReadNav,
    WorkWrite,
    ConfigManage,
    TaskControl,
}

impl ActionCategory {
    /// True for any category that mutates library, configuration, or job state.
    pub const fn is_write(self) -> bool {
        !matches!(self, Self::ReadNav)
    }
}

/// Authoritative execution category for known action keys so callers cannot disguise
/// mutating commands as `ActionCategory::ReadNav`.
pub fn canonical_category_for_action_key(action_key: &str) -> Option<ActionCategory> {
    match action_key {
        // Read & navigation actions (never mutate library or management state)
        "item.open"
        | "item.preview"
        | "item.inspect"
        | "work.open"
        | "work.preview"
        | "work.inspect"
        | "media.open"
        | "media.preview"
        | "view.open"
        | "view.refresh"
        | "job.viewResults"
        | "subscription.viewRuns" => Some(ActionCategory::ReadNav),

        // Library & view write actions (NEVER ReadNav)
        "work.rate" | "work.clearRating" | "work.clear_rating" | "work.undoRating"
        | "work.undo_rating" | "rate_work" | "view.save" | "view.write" | "view.delete"
        | "view.rerandomize" => Some(ActionCategory::WorkWrite),

        // Management configuration writes
        "mount.publish"
        | "daemon.manage"
        | "remote.manage"
        | "subscription.add"
        | "subscription.edit"
        | "subscription.toggleEnabled"
        | "subscription.syncPaid"
        | "route.refresh" => Some(ActionCategory::ConfigManage),

        // Task / job control writes
        "job.pause"
        | "job.resume"
        | "job.cancel"
        | "job.retry"
        | "subscription.runNow"
        | "subscription.run_now" => Some(ActionCategory::TaskControl),

        _ => None,
    }
}

fn is_rating_action_key(action_key: &str) -> bool {
    matches!(
        action_key,
        "work.rate"
            | "work.clearRating"
            | "work.clear_rating"
            | "work.undoRating"
            | "work.undo_rating"
    )
}

fn is_undo_action_key(action_key: &str) -> bool {
    matches!(action_key, "work.undoRating" | "work.undo_rating")
}

/// Extract a `RatingPatch` from `FrozenActionTarget::params`, supporting both raw `RatingPatch`
/// payloads and structured undo envelopes `{"patch": ..., "undo_of_command_id": ...}`.
pub fn parse_rating_patch_from_params(
    params: &serde_json::Value,
) -> Result<RatingPatch, serde_json::Error> {
    if let Some(inner) = params.get("patch") {
        serde_json::from_value(inner.clone())
    } else {
        serde_json::from_value(params.clone())
    }
}

fn extract_undo_of_command_id(params: &serde_json::Value) -> Option<String> {
    params
        .get("undo_of_command_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Typed Work rating input supporting stars (1..=5), explicit clear (0 / Clear),
/// and exact historical values (e.g. `0` or `79`) for faithful Undo restoration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkRatingInput {
    Stars { stars: u8 },
    Clear,
    Exact { rating100: i64 },
}

impl WorkRatingInput {
    /// Convert to a `trove_core::library::catalog::projection::RatingPatch`:
    /// - `Stars(1..=5)` -> `Set { value: 20, 40, 60, 80, 100 }`
    /// - `Stars(0)` or `Clear` -> `Clear` (explicit property deletion)
    /// - `Exact(v)` (`0..=100`) -> `Set { value: v }` (preserves historical 0 or 79)
    pub fn to_rating_patch(self) -> Result<RatingPatch, UiError> {
        match self {
            Self::Stars { stars } => RatingPatch::from_stars(stars).map_err(UiError::from),
            Self::Clear => Ok(RatingPatch::Clear),
            Self::Exact { rating100 } => {
                if !(0..=100).contains(&rating100) {
                    Err(UiError::invalid_argument(
                        "rating100 must be between 0 and 100",
                    ))
                } else {
                    Ok(RatingPatch::Set { value: rating100 })
                }
            }
        }
    }

    pub fn target_rating100(self) -> Result<Option<i64>, UiError> {
        match self.to_rating_patch()? {
            RatingPatch::Set { value } => Ok(Some(value)),
            RatingPatch::Clear => Ok(None),
            RatingPatch::Keep => Ok(None),
        }
    }
}

/// True when `trove:rating100` is present, including historical `0` (A06).
/// Missing (`None`) is the ONLY unrated state.
pub const fn is_work_rated(rating100: Option<i64>) -> bool {
    rating100.is_some()
}

/// Exact `>= 20 * min_stars` comparison without rounding historical values (A06):
/// historical `79` returns `false` for 4-star (`>= 80`), while `80` returns `true`.
pub fn matches_min_stars(rating100: Option<i64>, min_stars: u8) -> bool {
    if min_stars == 0 {
        return true;
    }
    let threshold = i64::from(min_stars) * 20;
    rating100.is_some_and(|score| score >= threshold)
}

/// Frozen payload committed at dispatch time so concurrent selection changes never hijack targets.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenActionTarget {
    pub target_entity_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::item_version_serde::option"
    )]
    pub expected_version: Option<ItemVersion>,
    pub params: serde_json::Value,
    /// Previous Work rating captured before mutation (for Undo token construction).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_rating100: Option<i64>,
    /// Whether the active view filter may exclude this Work after rating (e.g. "Unrated").
    #[serde(default)]
    pub active_filter_may_exclude: bool,
}

/// Undo token generated when a Work rating succeeds (A06).
/// Dispatches a brand-new command guarded by `confirmed_version`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UndoToken {
    pub work_id: String,
    /// `None` restores the missing (unrated) attribute via `Clear`; `Some(v)` restores exact `v`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_rating100: Option<i64>,
    #[serde(with = "crate::item_version_serde")]
    pub confirmed_version: ItemVersion,
    pub original_command_id: String,
    pub retain_playback: bool,
}

/// Durable receipt returned upon command completion.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandReceipt {
    pub command_id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::item_version_serde::option"
    )]
    pub confirmed_version: Option<ItemVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_rating100: Option<i64>,
    #[serde(default)]
    pub rating_cleared: bool,
    #[serde(default)]
    pub skipped_locked_fields: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undo_token: Option<UndoToken>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<serde_json::Value>,
}

/// Lifecycle status of a tracked command in `ActionCenter`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum CommandStatus {
    Queued,
    Pending,
    Succeeded { receipt: Box<CommandReceipt> },
    Failed { error: UiError },
    UnknownAwaitingReconcile { reason: String },
}

/// Complete tracked command record retained independently of any view pane.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionRecord {
    pub command_id: String,
    pub category: ActionCategory,
    pub action_key: String,
    pub target_entity_id: String,
    pub frozen: FrozenActionTarget,
    pub idempotent_reconcilable: bool,
    /// Original command ID being undone when this record was created by `ActionIntent::DispatchUndo` (A06).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undo_of_command_id: Option<String>,
    pub status: CommandStatus,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl ActionRecord {
    pub fn is_undo(&self) -> bool {
        self.undo_of_command_id.is_some() || is_undo_action_key(&self.action_key)
    }
}

/// Persisted record for unresolved commands surviving process restart (§06).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersistedPendingCommand {
    pub command_id: String,
    pub category: ActionCategory,
    pub action_key: String,
    pub target_entity_id: String,
    pub frozen: FrozenActionTarget,
    pub idempotent_reconcilable: bool,
    pub created_at_ms: u64,
}

/// Snapshot emitted by `ActionCenter`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionCenterSnapshot {
    pub commands: BTreeMap<String, ActionRecord>,
    pub active_by_entity: BTreeMap<String, String>,
    pub unresolved_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_undo: Option<UndoToken>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumed_undo_command_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_persist_error: Option<UiError>,
    #[serde(default)]
    pub read_only_ceiling: bool,
    pub closed: bool,
}

/// Intents driving `ActionCenter`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ActionIntent {
    /// Enforce or lift a read-only ceiling at the Rust `ActionCenter` boundary.
    /// When `true`, all mutating commands are rejected with `UiErrorCode::PermissionDenied`
    /// before emitting any `ActionWork`.
    SetReadOnlyCeiling { read_only: bool },
    /// Submit a generic typed command with an explicit UUIDv7 `command_id`.
    /// Duplicate clicks while an identical pending/queued command exists are deduplicated idempotently!
    Dispatch {
        command_id: String,
        category: ActionCategory,
        action_key: String,
        frozen: FrozenActionTarget,
        idempotent_reconcilable: bool,
    },
    /// Convenience intent to rate or clear a Work's `trove:rating100` (A06).
    RateWork {
        command_id: String,
        work_id: String,
        binding_id: Option<String>,
        #[serde(default, with = "crate::item_version_serde::option")]
        expected_version: Option<ItemVersion>,
        previous_rating100: Option<i64>,
        input: WorkRatingInput,
        active_filter_may_exclude: bool,
    },
    /// Dispatch a brand-new undo command against `undo_token.confirmed_version` (A06).
    DispatchUndo {
        new_command_id: String,
        undo_token: UndoToken,
    },
    /// Mark all currently pending commands as `UnknownAwaitingReconcile` on transport disconnect/timeout.
    ConnectionInterrupted { reason: String },
    /// Reconcile all `UnknownAwaitingReconcile` commands by their original `command_id` on reconnect.
    /// Non-reconcilable commands stay `UnknownAwaitingReconcile` and NEVER fabricate a retry!
    ReconcilePending,
    /// Dismiss a settled (Succeeded / Failed) command from the activity log.
    DismissSettled { command_id: String },
    /// Gracefully close the UI handle without cancelling durable backend execution;
    /// persists unresolved command IDs for restart recovery.
    Close,
}

/// Asynchronous work emitted by `ActionCenter`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ActionWork {
    ExecuteCommand {
        command_id: String,
        category: ActionCategory,
        action_key: String,
        frozen: FrozenActionTarget,
    },
    ExecuteWorkRating {
        command_id: String,
        work_id: String,
        patch: RatingPatch,
        #[serde(default, with = "crate::item_version_serde::option")]
        expected_version: Option<ItemVersion>,
    },
    ReconcileCommand {
        command_id: String,
        category: ActionCategory,
        action_key: String,
        target_entity_id: String,
        frozen: FrozenActionTarget,
    },
    PersistUnresolved {
        commands: Vec<PersistedPendingCommand>,
    },
}

/// Asynchronous replies returned to `ActionCenter`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ActionReply {
    Succeeded {
        command_id: String,
        receipt: Box<CommandReceipt>,
    },
    Failed {
        command_id: String,
        error: UiError,
    },
    /// Receipt was dropped / timed out / transport broke — outcome is genuinely unknown!
    OutcomeUnknown {
        command_id: String,
        reason: String,
    },
    Reconciled {
        command_id: String,
        outcome: ReconcileOutcome,
    },
    UnresolvedPersisted,
    PersistFailed {
        error: UiError,
    },
}

/// Result of reconciling an uncertain command by its original `command_id`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReconcileOutcome {
    ConfirmedSucceeded {
        receipt: Box<CommandReceipt>,
    },
    ConfirmedNotApplied,
    ConfirmedFailed {
        error: UiError,
    },
    Conflict {
        error: UiError,
    },
    NotFoundOnServer,
    StillPending,
    /// Transient transport/timeout/unavailable failure during reconciliation.
    /// Keeps the command in `UnknownAwaitingReconcile`, preserves the original `command_id`,
    /// and retains the per-entity serialization lock until reconciliation succeeds.
    Unknown {
        reason: String,
    },
}

/// Business facts emitted by `ActionCenter`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ActionFact {
    DuplicateDeduplicated {
        existing_command_id: String,
        target_entity_id: String,
        action_key: String,
    },
    /// Targeted invalidation for ONLY `work_id` (stale receipt for A while viewing B updates ONLY A!).
    WorkRatingCommitted {
        command_id: String,
        work_id: String,
        previous_rating100: Option<i64>,
        new_rating100: Option<i64>,
        #[serde(default, with = "crate::item_version_serde::option")]
        confirmed_version: Option<ItemVersion>,
        retain_playback: bool,
        undo_token: Option<UndoToken>,
    },
    ConflictRequiresReload {
        command_id: String,
        target_entity_id: String,
        reason: String,
    },
    AwaitingReconcile {
        command_id: String,
        reason: String,
    },
    CommandRejected {
        command_id: String,
        action_key: String,
        error: UiError,
    },
    /// Emitted whenever an undo token's original command ID is consumed so Inspector
    /// sessions filter it out without client-side undo ID caches (Sink 9).
    UndoConsumed {
        original_command_id: String,
        undo_command_id: String,
    },
    Closed {
        unresolved_commands: Vec<PersistedPendingCommand>,
    },
}

/// Allowlisted metric categories for `ActionCenter`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionMetric {
    CommandDispatched,
    CommandSucceeded,
    CommandFailed,
    CommandUnknown,
    CommandReconciled,
    UndoDispatched,
}

impl ActionCenterSnapshot {
    /// Exactly the commands which may have reached durable storage.
    pub fn unresolved_commands(&self) -> Vec<PersistedPendingCommand> {
        unresolved_from_records(&self.commands)
    }
}

fn unresolved_from_records(
    records: &BTreeMap<String, ActionRecord>,
) -> Vec<PersistedPendingCommand> {
    records
        .values()
        .filter(|rec| {
            matches!(
                rec.status,
                CommandStatus::Pending | CommandStatus::UnknownAwaitingReconcile { .. }
            )
        })
        .map(|rec| PersistedPendingCommand {
            command_id: rec.command_id.clone(),
            category: rec.category,
            action_key: rec.action_key.clone(),
            target_entity_id: rec.target_entity_id.clone(),
            frozen: rec.frozen.clone(),
            idempotent_reconcilable: rec.idempotent_reconcilable,
            created_at_ms: rec.created_at_ms,
        })
        .collect()
}

/// Portable `rust-state` feature owning per-entity serialized commands, receipts,
/// reconciliation, and Work rating + Undo semantics.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ActionCenter {
    commands: BTreeMap<String, ActionRecord>,
    active_by_entity: BTreeMap<String, String>,
    entity_queues: BTreeMap<String, VecDeque<String>>,
    active_tasks: BTreeMap<String, TaskId>,
    reconcile_tasks: BTreeMap<String, TaskId>,
    persist_slot: Option<TaskId>,
    pending_close_unresolved: Option<Vec<PersistedPendingCommand>>,
    last_persist_error: Option<UiError>,
    latest_undo: Option<UndoToken>,
    /// Consumed `UndoToken::original_command_id`s preventing duplicate / double-undo replay (A06).
    consumed_undo_tokens: BTreeSet<String>,
    read_only_ceiling: bool,
    closing: bool,
    closed: bool,
}

impl ActionCenter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Restore unresolved commands persisted before a previous exit or crash.
    ///
    /// Restored commands hold their per-entity serialization slot until reconciled so
    /// subsequent clicks on the same entity cannot race ahead of an uncertain mutation.
    pub fn from_persisted(unresolved: Vec<PersistedPendingCommand>) -> Self {
        let mut center = Self::new();
        for item in unresolved {
            let cmd_id = item.command_id.clone();
            let entity_id = item.target_entity_id.clone();
            let undo_of_command_id = extract_undo_of_command_id(&item.frozen.params);
            let record = ActionRecord {
                command_id: cmd_id.clone(),
                category: item.category,
                action_key: item.action_key,
                target_entity_id: entity_id.clone(),
                frozen: item.frozen,
                idempotent_reconcilable: item.idempotent_reconcilable,
                undo_of_command_id,
                status: CommandStatus::UnknownAwaitingReconcile {
                    reason: "restored_after_restart".into(),
                },
                created_at_ms: item.created_at_ms,
                updated_at_ms: item.created_at_ms,
            };
            center.commands.insert(cmd_id.clone(), record);
            match center.active_by_entity.entry(entity_id) {
                std::collections::btree_map::Entry::Vacant(vacant) => {
                    vacant.insert(cmd_id);
                }
                std::collections::btree_map::Entry::Occupied(occupied) => {
                    center
                        .entity_queues
                        .entry(occupied.key().clone())
                        .or_default()
                        .push_back(cmd_id);
                }
            }
        }
        center
    }

    /// Export unresolved (`Pending` or `UnknownAwaitingReconcile`) commands that may have been
    /// transmitted to the server for durable restart recovery (§06).
    ///
    /// Locally `Queued` commands have never been transmitted and are excluded so restart
    /// reconciliation never treats an unsent click as an uncertain server mutation.
    pub fn unresolved_commands(&self) -> Vec<PersistedPendingCommand> {
        unresolved_from_records(&self.commands)
    }

    pub fn get(&self, command_id: &str) -> Option<&ActionRecord> {
        self.commands.get(command_id)
    }

    pub fn is_undo_token_consumed(&self, original_command_id: &str) -> bool {
        self.consumed_undo_tokens.contains(original_command_id)
    }

    fn find_in_flight_undo_for(&self, original_command_id: &str) -> Option<String> {
        self.commands.values().find_map(|rec| {
            let unresolved = matches!(
                rec.status,
                CommandStatus::Queued
                    | CommandStatus::Pending
                    | CommandStatus::UnknownAwaitingReconcile { .. }
            );
            (unresolved && rec.undo_of_command_id.as_deref() == Some(original_command_id))
                .then(|| rec.command_id.clone())
        })
    }

    fn find_duplicate_in_flight(
        &self,
        target_entity_id: &str,
        action_key: &str,
        params: &serde_json::Value,
    ) -> Option<String> {
        if let Some(active_id) = self.active_by_entity.get(target_entity_id)
            && let Some(rec) = self.commands.get(active_id)
            && rec.action_key == action_key
            && rec.frozen.params == *params
        {
            return Some(rec.command_id.clone());
        }
        if let Some(queue) = self.entity_queues.get(target_entity_id) {
            for queued_id in queue {
                if let Some(rec) = self.commands.get(queued_id)
                    && rec.action_key == action_key
                    && rec.frozen.params == *params
                {
                    return Some(rec.command_id.clone());
                }
            }
        }
        None
    }

    fn enqueue_or_start(&mut self, record: ActionRecord, cx: &mut Context<ActionWork, ActionFact>) {
        if self.commands.contains_key(&record.command_id) {
            cx.fact(ActionFact::DuplicateDeduplicated {
                existing_command_id: record.command_id,
                target_entity_id: record.target_entity_id,
                action_key: record.action_key,
            });
            return;
        }
        if let Some(existing_id) = self.find_duplicate_in_flight(
            &record.target_entity_id,
            &record.action_key,
            &record.frozen.params,
        ) {
            cx.fact(ActionFact::DuplicateDeduplicated {
                existing_command_id: existing_id,
                target_entity_id: record.target_entity_id,
                action_key: record.action_key,
            });
            return;
        }

        let cmd_id = record.command_id.clone();
        let entity_id = record.target_entity_id.clone();
        self.commands.insert(cmd_id.clone(), record);

        if self.active_by_entity.contains_key(&entity_id) {
            self.entity_queues
                .entry(entity_id)
                .or_default()
                .push_back(cmd_id);
        } else {
            self.start_command(&cmd_id, cx);
        }
    }

    fn blocked_by_read_only(&self, category: ActionCategory, action_key: &str) -> bool {
        if !self.read_only_ceiling {
            return false;
        }
        let canonical = canonical_category_for_action_key(action_key);
        category.is_write() || canonical != Some(ActionCategory::ReadNav)
    }

    fn reject_queued_writes_for_read_only(&mut self, cx: &mut Context<ActionWork, ActionFact>) {
        if !self.read_only_ceiling {
            return;
        }
        let now = cx.now_ms();
        let mut empty_entities = Vec::new();
        for (entity_id, queue) in &mut self.entity_queues {
            let mut kept = VecDeque::with_capacity(queue.len());
            while let Some(cmd_id) = queue.pop_front() {
                let should_reject = self.commands.get(&cmd_id).is_some_and(|rec| {
                    matches!(rec.status, CommandStatus::Queued)
                        && (rec.category.is_write()
                            || canonical_category_for_action_key(&rec.action_key)
                                != Some(ActionCategory::ReadNav))
                });
                if should_reject {
                    if let Some(rec) = self.commands.get_mut(&cmd_id) {
                        let action_key = rec.action_key.clone();
                        let error = UiError::permission_denied(format!(
                            "action `{action_key}` rejected: read-only ceiling activated before dispatch"
                        ));
                        rec.status = CommandStatus::Failed {
                            error: error.clone(),
                        };
                        rec.updated_at_ms = now;
                        cx.fact(ActionFact::CommandRejected {
                            command_id: cmd_id,
                            action_key,
                            error,
                        });
                    }
                } else {
                    kept.push_back(cmd_id);
                }
            }
            *queue = kept;
            if queue.is_empty() {
                empty_entities.push(entity_id.clone());
            }
        }
        for entity_id in empty_entities {
            self.entity_queues.remove(&entity_id);
        }
    }

    fn start_command(
        &mut self,
        command_id: &str,
        cx: &mut Context<ActionWork, ActionFact>,
    ) -> bool {
        let Some((category, action_key, is_queued)) = self.commands.get(command_id).map(|rec| {
            (
                rec.category,
                rec.action_key.clone(),
                matches!(rec.status, CommandStatus::Queued),
            )
        }) else {
            return false;
        };
        if !is_queued {
            return false;
        }
        if self.blocked_by_read_only(category, &action_key) {
            let error = UiError::permission_denied(format!(
                "action `{action_key}` rejected before dispatch: read-only ceiling is active"
            ));
            if let Some(rec) = self.commands.get_mut(command_id) {
                rec.status = CommandStatus::Failed {
                    error: error.clone(),
                };
                rec.updated_at_ms = cx.now_ms();
            }
            cx.fact(ActionFact::CommandRejected {
                command_id: command_id.to_owned(),
                action_key,
                error,
            });
            return false;
        }

        let Some(rec) = self.commands.get_mut(command_id) else {
            return false;
        };
        rec.status = CommandStatus::Pending;
        rec.updated_at_ms = cx.now_ms();
        let entity_id = rec.target_entity_id.clone();
        self.active_by_entity
            .insert(entity_id, command_id.to_owned());

        let work = if is_rating_action_key(&rec.action_key) {
            let patch =
                parse_rating_patch_from_params(&rec.frozen.params).unwrap_or(RatingPatch::Keep);
            ActionWork::ExecuteWorkRating {
                command_id: rec.command_id.clone(),
                work_id: rec.target_entity_id.clone(),
                patch,
                expected_version: rec.frozen.expected_version.clone(),
            }
        } else {
            ActionWork::ExecuteCommand {
                command_id: rec.command_id.clone(),
                category: rec.category,
                action_key: rec.action_key.clone(),
                frozen: rec.frozen.clone(),
            }
        };
        let task = cx.run(work);
        self.active_tasks.insert(command_id.to_owned(), task);
        true
    }

    fn release_entity_and_pump(
        &mut self,
        entity_id: &str,
        settled_command_id: &str,
        cx: &mut Context<ActionWork, ActionFact>,
    ) {
        if self.active_by_entity.get(entity_id).map(String::as_str) == Some(settled_command_id) {
            self.active_by_entity.remove(entity_id);
        }
        if let Some(queue) = self.entity_queues.get_mut(entity_id) {
            queue.retain(|id| id != settled_command_id);
        }
        while !self.active_by_entity.contains_key(entity_id) {
            let Some(next_id) = self
                .entity_queues
                .get_mut(entity_id)
                .and_then(VecDeque::pop_front)
            else {
                break;
            };
            if self
                .entity_queues
                .get(entity_id)
                .is_some_and(VecDeque::is_empty)
            {
                self.entity_queues.remove(entity_id);
            }
            let is_queued = self
                .commands
                .get(&next_id)
                .is_some_and(|rec| matches!(rec.status, CommandStatus::Queued));
            if is_queued {
                if self.start_command(&next_id, cx) {
                    break;
                }
                // Queued write rejected by read-only ceiling; continue draining queue.
                continue;
            }
            // If a restored command was waiting behind another restored command on the same entity,
            // promote it to hold the entity slot without re-dispatching an uncertain write.
            if self.commands.get(&next_id).is_some_and(|rec| {
                matches!(rec.status, CommandStatus::UnknownAwaitingReconcile { .. })
            }) {
                self.active_by_entity
                    .insert(entity_id.to_owned(), next_id.clone());
                self.reconcile_one(&next_id, cx);
                break;
            }
        }
    }

    fn finalize_succeeded(
        &mut self,
        command_id: &str,
        mut receipt: CommandReceipt,
        cx: &mut Context<ActionWork, ActionFact>,
    ) {
        let Some(rec) = self.commands.get_mut(command_id) else {
            return;
        };
        let entity_id = rec.target_entity_id.clone();
        let is_rating = is_rating_action_key(&rec.action_key);
        let is_undo = rec.is_undo();
        let undo_of_command_id = rec.undo_of_command_id.clone();
        let prev_rating = rec.frozen.previous_rating100;
        let retain_playback = rec.frozen.active_filter_may_exclude;

        if is_rating {
            let new_rating = if receipt.rating_cleared {
                None
            } else {
                receipt.new_rating100
            };
            let undo_token = if is_undo {
                // Undo consumes the original token and NEVER mints a secondary undo-of-undo token (A06)!
                if let Some(orig_id) = &undo_of_command_id {
                    self.consumed_undo_tokens.insert(orig_id.clone());
                    if self
                        .latest_undo
                        .as_ref()
                        .is_some_and(|tok| tok.original_command_id == *orig_id)
                    {
                        self.latest_undo = None;
                    }
                    cx.fact(ActionFact::UndoConsumed {
                        original_command_id: orig_id.clone(),
                        undo_command_id: command_id.to_owned(),
                    });
                }
                None
            } else {
                let tok = receipt.undo_token.clone().or_else(|| {
                    receipt.confirmed_version.clone().map(|ver| UndoToken {
                        work_id: entity_id.clone(),
                        restore_rating100: prev_rating,
                        confirmed_version: ver,
                        original_command_id: command_id.to_owned(),
                        retain_playback,
                    })
                });
                if let Some(t) = &tok {
                    self.latest_undo = Some(t.clone());
                }
                tok
            };
            receipt.undo_token = undo_token.clone();
            cx.fact(ActionFact::WorkRatingCommitted {
                command_id: command_id.to_owned(),
                work_id: entity_id.clone(),
                previous_rating100: prev_rating,
                new_rating100: new_rating,
                confirmed_version: receipt.confirmed_version.clone(),
                retain_playback,
                undo_token,
            });
        }

        rec.status = CommandStatus::Succeeded {
            receipt: Box::new(receipt),
        };
        rec.updated_at_ms = cx.now_ms();
        self.release_entity_and_pump(&entity_id, command_id, cx);
    }

    fn finalize_failed(
        &mut self,
        command_id: &str,
        error: UiError,
        cx: &mut Context<ActionWork, ActionFact>,
    ) {
        let Some(rec) = self.commands.get_mut(command_id) else {
            return;
        };
        let entity_id = rec.target_entity_id.clone();
        let undo_of = rec.undo_of_command_id.clone();
        let is_conflict = matches!(
            error.code,
            UiErrorCode::Conflict | UiErrorCode::VersionChanged
        );
        if is_conflict {
            cx.fact(ActionFact::ConflictRequiresReload {
                command_id: command_id.to_owned(),
                target_entity_id: entity_id.clone(),
                reason: error.message.clone(),
            });
        }
        rec.status = CommandStatus::Failed { error };
        rec.updated_at_ms = cx.now_ms();
        if is_conflict
            && let Some(orig_id) = undo_of
            && self
                .latest_undo
                .as_ref()
                .is_some_and(|tok| tok.original_command_id == orig_id)
        {
            self.latest_undo = None;
        }
        self.release_entity_and_pump(&entity_id, command_id, cx);
    }

    /// Reconcile only the head of each entity queue. A restored command already
    /// crossed the durable boundary, so even its first dispatch here is a read.
    fn reconcile_one(&mut self, command_id: &str, cx: &mut Context<ActionWork, ActionFact>) {
        let Some(rec) = self.commands.get(command_id) else {
            return;
        };
        if !rec.idempotent_reconcilable
            || !matches!(rec.status, CommandStatus::UnknownAwaitingReconcile { .. })
            || self.reconcile_tasks.contains_key(command_id)
        {
            return;
        }
        let task = cx.run(ActionWork::ReconcileCommand {
            command_id: rec.command_id.clone(),
            category: rec.category,
            action_key: rec.action_key.clone(),
            target_entity_id: rec.target_entity_id.clone(),
            frozen: rec.frozen.clone(),
        });
        self.reconcile_tasks.insert(command_id.to_owned(), task);
    }

    fn mark_unknown(
        &mut self,
        command_id: &str,
        reason: String,
        cx: &mut Context<ActionWork, ActionFact>,
    ) {
        let Some(rec) = self.commands.get_mut(command_id) else {
            return;
        };
        rec.status = CommandStatus::UnknownAwaitingReconcile {
            reason: reason.clone(),
        };
        rec.updated_at_ms = cx.now_ms();
        cx.fact(ActionFact::AwaitingReconcile {
            command_id: command_id.to_owned(),
            reason,
        });
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActionExpected {
    Write(String),
    Reconcile(String),
    Persist,
}
impl Feature for ActionCenter {
    type ExpectedReply = ActionExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use ActionExpected as E;
        use ActionWork as W;
        match work {
            W::ExecuteCommand { command_id, .. } | W::ExecuteWorkRating { command_id, .. } => {
                E::Write(command_id.clone())
            }
            W::ReconcileCommand { command_id, .. } => E::Reconcile(command_id.clone()),
            W::PersistUnresolved { .. } => E::Persist,
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use ActionExpected as E;
        use ActionReply as R;
        let owner = match expected {
            E::Write(cmd) => self.active_tasks.get(cmd).copied(),
            E::Reconcile(cmd) => self.reconcile_tasks.get(cmd).copied(),
            E::Persist => self.persist_slot,
        };
        if owner != Some(id) {
            return false;
        }
        match (expected, reply) {
            (
                E::Write(cmd),
                R::Succeeded {
                    command_id,
                    receipt,
                },
            ) => cmd == command_id && receipt.command_id == *cmd,
            (
                E::Write(cmd),
                R::Failed { command_id, .. } | R::OutcomeUnknown { command_id, .. },
            ) => cmd == command_id,
            (
                E::Reconcile(cmd),
                R::Reconciled {
                    command_id,
                    outcome,
                },
            ) => {
                cmd == command_id
                    && !matches!(outcome,ReconcileOutcome::ConfirmedSucceeded{receipt} if receipt.command_id!=*cmd)
            }
            (E::Persist, R::UnresolvedPersisted | R::PersistFailed { .. }) => true,
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.action_center/v3";

    type Intent = ActionIntent;
    type Reply = ActionReply;
    type Work = ActionWork;
    type Fact = ActionFact;
    type View = ActionCenterSnapshot;
    type Metric = ActionMetric;

    fn view(&self) -> Self::View {
        let unresolved_count = self
            .commands
            .values()
            .filter(|rec| {
                matches!(
                    rec.status,
                    CommandStatus::Queued
                        | CommandStatus::Pending
                        | CommandStatus::UnknownAwaitingReconcile { .. }
                )
            })
            .count();
        ActionCenterSnapshot {
            commands: self.commands.clone(),
            active_by_entity: self.active_by_entity.clone(),
            unresolved_count,
            latest_undo: self.latest_undo.clone(),
            consumed_undo_command_ids: self.consumed_undo_tokens.iter().cloned().collect(),
            last_persist_error: self.last_persist_error.clone(),
            read_only_ceiling: self.read_only_ceiling,
            closed: self.closed,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        // Disconnect may retire several active commands. A transient
        // reconciliation reply leaves precisely one outcome unresolved.
        let mut out: Vec<_> = step
            .facts
            .iter()
            .filter_map(|fact| {
                matches!(fact, ActionFact::AwaitingReconcile { .. })
                    .then_some(ActionMetric::CommandUnknown)
            })
            .collect();
        if out.is_empty()
            && let Input::Receive { reply, .. } = input
        {
            match reply {
                ActionReply::Succeeded { .. } => out.push(ActionMetric::CommandSucceeded),
                ActionReply::Failed { .. } => out.push(ActionMetric::CommandFailed),
                ActionReply::Reconciled { .. } => out.push(ActionMetric::CommandReconciled),
                _ => {}
            }
        }
        for effect in &step.effects {
            if let rust_state::Effect::Run {
                work:
                    ActionWork::ExecuteCommand { command_id, .. }
                    | ActionWork::ExecuteWorkRating { command_id, .. },
                ..
            } = effect
            {
                out.push(
                    if self
                        .commands
                        .get(command_id)
                        .is_some_and(ActionRecord::is_undo)
                    {
                        ActionMetric::UndoDispatched
                    } else {
                        ActionMetric::CommandDispatched
                    },
                );
            }
        }
        out
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        if self.closed {
            return;
        }
        if self.closing {
            if let Input::Receive { id, reply } = input
                && self.persist_slot == Some(*id)
            {
                match reply {
                    ActionReply::UnresolvedPersisted => {
                        self.persist_slot = None;
                        self.closing = false;
                        self.closed = true;
                        self.last_persist_error = None;
                        let unresolved_commands =
                            self.pending_close_unresolved.take().unwrap_or_default();
                        cx.fact(ActionFact::Closed {
                            unresolved_commands,
                        });
                    }
                    ActionReply::PersistFailed { error } => {
                        self.persist_slot = None;
                        self.closing = false;
                        self.closed = true;
                        self.last_persist_error = Some(error.clone());
                        // Preserve unresolved commands intact when durable persistence fails.
                        let unresolved_commands = self
                            .pending_close_unresolved
                            .clone()
                            .unwrap_or_else(|| self.unresolved_commands());
                        cx.fact(ActionFact::Closed {
                            unresolved_commands,
                        });
                    }
                    _ => {}
                }
            }
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                ActionIntent::SetReadOnlyCeiling { read_only } => {
                    self.read_only_ceiling = *read_only;
                    if *read_only {
                        // Reject NOT-YET-DISPATCHED queued writes immediately while keeping
                        // already-in-flight (`Pending`) and `UnknownAwaitingReconcile` commands
                        // eligible for receipt reconciliation.
                        self.reject_queued_writes_for_read_only(cx);
                    }
                }
                ActionIntent::Dispatch {
                    command_id,
                    category,
                    action_key,
                    frozen,
                    idempotent_reconcilable,
                } => {
                    let canonical = canonical_category_for_action_key(action_key);
                    if let Some(expected_cat) = canonical
                        && *category != expected_cat
                    {
                        let error = UiError::invalid_argument(format!(
                            "action `{action_key}` category mismatch: expected `{expected_cat:?}`, got `{category:?}`"
                        ));
                        let now = cx.now_ms();
                        self.commands.insert(
                            command_id.clone(),
                            ActionRecord {
                                command_id: command_id.clone(),
                                category: expected_cat,
                                action_key: action_key.clone(),
                                target_entity_id: frozen.target_entity_id.clone(),
                                frozen: frozen.clone(),
                                idempotent_reconcilable: *idempotent_reconcilable,
                                undo_of_command_id: None,
                                status: CommandStatus::Failed {
                                    error: error.clone(),
                                },
                                created_at_ms: now,
                                updated_at_ms: now,
                            },
                        );
                        cx.fact(ActionFact::CommandRejected {
                            command_id: command_id.clone(),
                            action_key: action_key.clone(),
                            error,
                        });
                        return;
                    }
                    let effective_category = canonical.unwrap_or(*category);
                    if self.read_only_ceiling
                        && (effective_category.is_write()
                            || canonical != Some(ActionCategory::ReadNav))
                    {
                        let error = UiError::permission_denied(format!(
                            "action `{action_key}` rejected: read-only ceiling is active"
                        ));
                        let now = cx.now_ms();
                        self.commands.insert(
                            command_id.clone(),
                            ActionRecord {
                                command_id: command_id.clone(),
                                category: effective_category,
                                action_key: action_key.clone(),
                                target_entity_id: frozen.target_entity_id.clone(),
                                frozen: frozen.clone(),
                                idempotent_reconcilable: *idempotent_reconcilable,
                                undo_of_command_id: None,
                                status: CommandStatus::Failed {
                                    error: error.clone(),
                                },
                                created_at_ms: now,
                                updated_at_ms: now,
                            },
                        );
                        cx.fact(ActionFact::CommandRejected {
                            command_id: command_id.clone(),
                            action_key: action_key.clone(),
                            error,
                        });
                        return;
                    }
                    let now = cx.now_ms();
                    let record = ActionRecord {
                        command_id: command_id.clone(),
                        category: effective_category,
                        action_key: action_key.clone(),
                        target_entity_id: frozen.target_entity_id.clone(),
                        frozen: frozen.clone(),
                        idempotent_reconcilable: *idempotent_reconcilable,
                        undo_of_command_id: extract_undo_of_command_id(&frozen.params),
                        status: CommandStatus::Queued,
                        created_at_ms: now,
                        updated_at_ms: now,
                    };
                    self.enqueue_or_start(record, cx);
                }
                ActionIntent::RateWork {
                    command_id,
                    work_id,
                    binding_id,
                    expected_version,
                    previous_rating100,
                    input,
                    active_filter_may_exclude,
                } => {
                    if self.read_only_ceiling {
                        let error = UiError::permission_denied(
                            "work rating rejected: read-only ceiling is active",
                        );
                        let now = cx.now_ms();
                        self.commands.insert(
                            command_id.clone(),
                            ActionRecord {
                                command_id: command_id.clone(),
                                category: ActionCategory::WorkWrite,
                                action_key: "work.rate".into(),
                                target_entity_id: work_id.clone(),
                                frozen: FrozenActionTarget {
                                    target_entity_id: work_id.clone(),
                                    binding_id: binding_id.clone(),
                                    expected_version: expected_version.clone(),
                                    params: serde_json::Value::Null,
                                    previous_rating100: *previous_rating100,
                                    active_filter_may_exclude: *active_filter_may_exclude,
                                },
                                idempotent_reconcilable: true,
                                undo_of_command_id: None,
                                status: CommandStatus::Failed {
                                    error: error.clone(),
                                },
                                created_at_ms: now,
                                updated_at_ms: now,
                            },
                        );
                        cx.fact(ActionFact::CommandRejected {
                            command_id: command_id.clone(),
                            action_key: "work.rate".into(),
                            error,
                        });
                        return;
                    }
                    let patch = match input.to_rating_patch() {
                        Ok(p) => p,
                        Err(err) => {
                            let now = cx.now_ms();
                            self.commands.insert(
                                command_id.clone(),
                                ActionRecord {
                                    command_id: command_id.clone(),
                                    category: ActionCategory::WorkWrite,
                                    action_key: "work.rate".into(),
                                    target_entity_id: work_id.clone(),
                                    frozen: FrozenActionTarget {
                                        target_entity_id: work_id.clone(),
                                        binding_id: binding_id.clone(),
                                        expected_version: expected_version.clone(),
                                        params: serde_json::Value::Null,
                                        previous_rating100: *previous_rating100,
                                        active_filter_may_exclude: *active_filter_may_exclude,
                                    },
                                    idempotent_reconcilable: true,
                                    undo_of_command_id: None,
                                    status: CommandStatus::Failed { error: err },
                                    created_at_ms: now,
                                    updated_at_ms: now,
                                },
                            );
                            return;
                        }
                    };
                    let action_key = match patch {
                        RatingPatch::Clear => "work.clearRating",
                        _ => "work.rate",
                    };
                    let params = serde_json::to_value(patch).unwrap_or(serde_json::Value::Null);
                    let now = cx.now_ms();
                    let record = ActionRecord {
                        command_id: command_id.clone(),
                        category: ActionCategory::WorkWrite,
                        action_key: action_key.into(),
                        target_entity_id: work_id.clone(),
                        frozen: FrozenActionTarget {
                            target_entity_id: work_id.clone(),
                            binding_id: binding_id.clone(),
                            expected_version: expected_version.clone(),
                            params,
                            previous_rating100: *previous_rating100,
                            active_filter_may_exclude: *active_filter_may_exclude,
                        },
                        idempotent_reconcilable: true,
                        undo_of_command_id: None,
                        status: CommandStatus::Queued,
                        created_at_ms: now,
                        updated_at_ms: now,
                    };
                    self.enqueue_or_start(record, cx);
                }
                ActionIntent::DispatchUndo {
                    new_command_id,
                    undo_token,
                } => {
                    let orig_id = undo_token.original_command_id.trim();
                    if orig_id.is_empty() {
                        let error =
                            UiError::invalid_argument("undo token missing original_command_id");
                        let now = cx.now_ms();
                        self.commands.insert(
                            new_command_id.clone(),
                            ActionRecord {
                                command_id: new_command_id.clone(),
                                category: ActionCategory::WorkWrite,
                                action_key: "work.undo_rating".into(),
                                target_entity_id: undo_token.work_id.clone(),
                                frozen: FrozenActionTarget {
                                    target_entity_id: undo_token.work_id.clone(),
                                    binding_id: None,
                                    expected_version: Some(undo_token.confirmed_version.clone()),
                                    params: serde_json::Value::Null,
                                    previous_rating100: None,
                                    active_filter_may_exclude: false,
                                },
                                idempotent_reconcilable: true,
                                undo_of_command_id: None,
                                status: CommandStatus::Failed {
                                    error: error.clone(),
                                },
                                created_at_ms: now,
                                updated_at_ms: now,
                            },
                        );
                        cx.fact(ActionFact::CommandRejected {
                            command_id: new_command_id.clone(),
                            action_key: "work.undo_rating".into(),
                            error,
                        });
                        return;
                    }
                    if self.read_only_ceiling {
                        let error = UiError::permission_denied(
                            "work rating undo rejected: read-only ceiling is active",
                        );
                        let now = cx.now_ms();
                        self.commands.insert(
                            new_command_id.clone(),
                            ActionRecord {
                                command_id: new_command_id.clone(),
                                category: ActionCategory::WorkWrite,
                                action_key: "work.undo_rating".into(),
                                target_entity_id: undo_token.work_id.clone(),
                                frozen: FrozenActionTarget {
                                    target_entity_id: undo_token.work_id.clone(),
                                    binding_id: None,
                                    expected_version: Some(undo_token.confirmed_version.clone()),
                                    params: serde_json::Value::Null,
                                    previous_rating100: None,
                                    active_filter_may_exclude: false,
                                },
                                idempotent_reconcilable: true,
                                undo_of_command_id: Some(orig_id.to_owned()),
                                status: CommandStatus::Failed {
                                    error: error.clone(),
                                },
                                created_at_ms: now,
                                updated_at_ms: now,
                            },
                        );
                        cx.fact(ActionFact::CommandRejected {
                            command_id: new_command_id.clone(),
                            action_key: "work.undo_rating".into(),
                            error,
                        });
                        return;
                    }
                    if self.consumed_undo_tokens.contains(orig_id) {
                        let error = UiError::failed_precondition(format!(
                            "undo token `{orig_id}` has already been consumed"
                        ));
                        let now = cx.now_ms();
                        self.commands.insert(
                            new_command_id.clone(),
                            ActionRecord {
                                command_id: new_command_id.clone(),
                                category: ActionCategory::WorkWrite,
                                action_key: "work.undo_rating".into(),
                                target_entity_id: undo_token.work_id.clone(),
                                frozen: FrozenActionTarget {
                                    target_entity_id: undo_token.work_id.clone(),
                                    binding_id: None,
                                    expected_version: Some(undo_token.confirmed_version.clone()),
                                    params: serde_json::Value::Null,
                                    previous_rating100: None,
                                    active_filter_may_exclude: false,
                                },
                                idempotent_reconcilable: true,
                                undo_of_command_id: Some(orig_id.to_owned()),
                                status: CommandStatus::Failed {
                                    error: error.clone(),
                                },
                                created_at_ms: now,
                                updated_at_ms: now,
                            },
                        );
                        cx.fact(ActionFact::CommandRejected {
                            command_id: new_command_id.clone(),
                            action_key: "work.undo_rating".into(),
                            error,
                        });
                        return;
                    }
                    if let Some(existing_cmd_id) = self.find_in_flight_undo_for(orig_id) {
                        cx.fact(ActionFact::DuplicateDeduplicated {
                            existing_command_id: existing_cmd_id,
                            target_entity_id: undo_token.work_id.clone(),
                            action_key: "work.undo_rating".into(),
                        });
                        return;
                    }
                    let patch = match undo_token.restore_rating100 {
                        Some(v) if !(0..=100).contains(&v) => {
                            let error = UiError::invalid_argument(
                                "undo restore_rating100 must be between 0 and 100",
                            );
                            let now = cx.now_ms();
                            self.commands.insert(
                                new_command_id.clone(),
                                ActionRecord {
                                    command_id: new_command_id.clone(),
                                    category: ActionCategory::WorkWrite,
                                    action_key: "work.undo_rating".into(),
                                    target_entity_id: undo_token.work_id.clone(),
                                    frozen: FrozenActionTarget {
                                        target_entity_id: undo_token.work_id.clone(),
                                        binding_id: None,
                                        expected_version: Some(
                                            undo_token.confirmed_version.clone(),
                                        ),
                                        params: serde_json::Value::Null,
                                        previous_rating100: None,
                                        active_filter_may_exclude: false,
                                    },
                                    idempotent_reconcilable: true,
                                    undo_of_command_id: Some(orig_id.to_owned()),
                                    status: CommandStatus::Failed {
                                        error: error.clone(),
                                    },
                                    created_at_ms: now,
                                    updated_at_ms: now,
                                },
                            );
                            cx.fact(ActionFact::CommandRejected {
                                command_id: new_command_id.clone(),
                                action_key: "work.undo_rating".into(),
                                error,
                            });
                            return;
                        }
                        Some(v) => RatingPatch::Set { value: v },
                        None => RatingPatch::Clear,
                    };
                    let params = serde_json::json!({
                        "patch": patch,
                        "undo_of_command_id": orig_id,
                    });
                    let now = cx.now_ms();
                    let record = ActionRecord {
                        command_id: new_command_id.clone(),
                        category: ActionCategory::WorkWrite,
                        action_key: "work.undo_rating".into(),
                        target_entity_id: undo_token.work_id.clone(),
                        frozen: FrozenActionTarget {
                            target_entity_id: undo_token.work_id.clone(),
                            binding_id: None,
                            expected_version: Some(undo_token.confirmed_version.clone()),
                            params,
                            previous_rating100: None,
                            active_filter_may_exclude: undo_token.retain_playback,
                        },
                        idempotent_reconcilable: true,
                        undo_of_command_id: Some(orig_id.to_owned()),
                        status: CommandStatus::Queued,
                        created_at_ms: now,
                        updated_at_ms: now,
                    };
                    self.enqueue_or_start(record, cx);
                }
                ActionIntent::ConnectionInterrupted { reason } => {
                    let in_flight: Vec<(String, TaskId)> =
                        std::mem::take(&mut self.active_tasks).into_iter().collect();
                    for (cmd_id, task_id) in in_flight {
                        cx.cancel(task_id);
                        self.mark_unknown(&cmd_id, reason.clone(), cx);
                    }
                }
                ActionIntent::ReconcilePending => {
                    let heads: Vec<_> = self.active_by_entity.values().cloned().collect();
                    for command_id in heads {
                        self.reconcile_one(&command_id, cx);
                    }
                }
                ActionIntent::DismissSettled { command_id } => {
                    let removable = self.commands.get(command_id).is_some_and(|rec| {
                        matches!(
                            rec.status,
                            CommandStatus::Succeeded { .. } | CommandStatus::Failed { .. }
                        )
                    });
                    if removable {
                        self.commands.remove(command_id);
                    }
                }
                ActionIntent::Close => {
                    let unresolved = self.unresolved_commands();
                    for task_id in std::mem::take(&mut self.active_tasks).into_values() {
                        cx.cancel(task_id);
                    }
                    for task_id in std::mem::take(&mut self.reconcile_tasks).into_values() {
                        cx.cancel(task_id);
                    }
                    // Await durable persistence of the unresolved command set (including empty
                    // sets to clear stale persisted entries) before marking closed.
                    self.closing = true;
                    self.last_persist_error = None;
                    self.pending_close_unresolved = Some(unresolved.clone());
                    cx.run_latest(
                        &mut self.persist_slot,
                        ActionWork::PersistUnresolved {
                            commands: unresolved,
                        },
                    );
                }
            },
            Input::Receive { id, reply } => match reply {
                ActionReply::Succeeded {
                    command_id,
                    receipt,
                } => {
                    self.active_tasks.remove(command_id);
                    self.finalize_succeeded(command_id, (**receipt).clone(), cx);
                }
                ActionReply::Failed { command_id, error } => {
                    self.active_tasks.remove(command_id);
                    if error.code == UiErrorCode::OutcomeUnknown {
                        self.mark_unknown(command_id, error.message.clone(), cx);
                    } else {
                        self.finalize_failed(command_id, error.clone(), cx);
                    }
                }
                ActionReply::OutcomeUnknown { command_id, reason } => {
                    self.active_tasks.remove(command_id);
                    self.mark_unknown(command_id, reason.clone(), cx);
                }
                ActionReply::Reconciled {
                    command_id,
                    outcome,
                } => {
                    self.reconcile_tasks.remove(command_id);
                    match outcome {
                        ReconcileOutcome::ConfirmedSucceeded { receipt } => {
                            self.finalize_succeeded(command_id, (**receipt).clone(), cx);
                        }
                        ReconcileOutcome::ConfirmedNotApplied
                        | ReconcileOutcome::NotFoundOnServer => {
                            self.finalize_failed(
                                command_id,
                                UiError::new(
                                    UiErrorCode::NotFound,
                                    "command was not applied on server; no automatic resend performed",
                                ),
                                cx,
                            );
                        }
                        ReconcileOutcome::Conflict { error } => {
                            let conflict_err = if error.code == UiErrorCode::Conflict {
                                error.clone()
                            } else {
                                UiError::conflict(error.message.clone())
                            };
                            self.finalize_failed(command_id, conflict_err, cx);
                        }
                        ReconcileOutcome::ConfirmedFailed { error } => {
                            self.finalize_failed(command_id, error.clone(), cx);
                        }
                        ReconcileOutcome::StillPending => {
                            self.mark_unknown(
                                command_id,
                                "command still pending on server".into(),
                                cx,
                            );
                        }
                        ReconcileOutcome::Unknown { reason } => {
                            // Transient reconciliation error: keep the entity queue held and
                            // preserve the original `command_id` for a subsequent reconcile retry.
                            self.mark_unknown(command_id, reason.clone(), cx);
                        }
                    }
                }
                ActionReply::UnresolvedPersisted => {
                    if self.persist_slot == Some(*id) {
                        self.persist_slot = None;
                    }
                    self.last_persist_error = None;
                }
                ActionReply::PersistFailed { error } => {
                    if self.persist_slot == Some(*id) {
                        self.persist_slot = None;
                    }
                    self.last_persist_error = Some(error.clone());
                }
            },
        }
    }
}
