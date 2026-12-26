//! Unified portable dual-class command journal covering BOTH:
//! - Class A: `PendingSaveAsCommand` / `PendingSaveAsLedger` (Save-As CAS checkpoints), AND
//! - Class B: ordinary `ActionCenter` commands (rating / undo / frozen write targets).
//!
//! Portable across Native (`JsonDirJournalStoragePort`) and `wasm32-unknown-unknown`
//! (host-supplied `CommandJournalStoragePort` over OPFS / IndexedDB). Guarantees
//! duplicate-command conflict detection, per-entity reconcile barriers, restart
//! hydration as `UnknownAwaitingReconcile`, and lost-receipt recovery strictly by
//! original `command_id` (Sink 10a).

use crate::{
    action_center::{
        ActionCategory, ActionCenter, ActionCenterSnapshot, ActionIntent, ActionRecord, ActionWork,
        CommandPersistenceStore, CommandStatus, FrozenActionTarget, PersistedPendingCommand,
        parse_rating_patch_from_params,
    },
    error::{UiError, UiErrorCode},
    view_editor::{PendingSaveAsCommand, PendingSaveAsKey, PendingSaveAsLedger},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

/// Canonical storage namespaces inside [`CommandJournalStoragePort`].
pub const JOURNAL_NS_ORDINARY: &str = "ordinary_commands";
pub const JOURNAL_NS_SAVE_AS: &str = "save_as_ledger";
pub const JOURNAL_NS_COLUMN_PREFS: &str = "list_column_preferences";

/// Unified portable storage port for Native (atomic filesystem) and WASM (OPFS / IndexedDB).
///
/// Supports atomic `load`, `save`, and `compare_and_swap` (CAS) so Save-As checkpoints
/// and ordinary command journals share one fail-closed durability contract without
/// client-side JSON schema duplication.
pub trait CommandJournalStoragePort:
    rust_runtime::SendOutsideWasm + rust_runtime::SyncOutsideWasm + 'static
{
    /// Load raw JSON payload for `(namespace, key)`, returning `Ok(None)` if absent.
    fn load(&self, namespace: &str, key: &str) -> Result<Option<String>, UiError>;

    /// Atomically replace (`Some(payload)`) or delete (`None`) the payload for `(namespace, key)`.
    fn save(&self, namespace: &str, key: &str, payload: Option<&str>) -> Result<(), UiError>;

    /// Atomically compare the current stored payload with `expected` and replace it
    /// with `next` only on exact match. Returns `Ok(true)` if swapped, `Ok(false)` on mismatch.
    fn compare_and_swap(
        &self,
        namespace: &str,
        key: &str,
        expected: Option<&str>,
        next: Option<&str>,
    ) -> Result<bool, UiError>;
}

/// Portable in-memory [`CommandJournalStoragePort`] with true mutex-serialized CAS.
#[derive(Debug, Default)]
pub struct InMemoryJournalStoragePort {
    slots: Mutex<BTreeMap<(String, String), String>>,
}

impl InMemoryJournalStoragePort {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> BTreeMap<(String, String), String> {
        self.slots.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl CommandJournalStoragePort for InMemoryJournalStoragePort {
    fn load(&self, namespace: &str, key: &str) -> Result<Option<String>, UiError> {
        Ok(self
            .slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(namespace.to_owned(), key.to_owned()))
            .cloned())
    }

    fn save(&self, namespace: &str, key: &str, payload: Option<&str>) -> Result<(), UiError> {
        let mut guard = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = (namespace.to_owned(), key.to_owned());
        match payload.filter(|s| !s.is_empty()) {
            Some(text) => {
                guard.insert(slot, text.to_owned());
            }
            None => {
                guard.remove(&slot);
            }
        }
        Ok(())
    }

    fn compare_and_swap(
        &self,
        namespace: &str,
        key: &str,
        expected: Option<&str>,
        next: Option<&str>,
    ) -> Result<bool, UiError> {
        let mut guard = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = (namespace.to_owned(), key.to_owned());
        let current = guard.get(&slot).map(String::as_str);
        let expected_norm = expected.filter(|s| !s.is_empty());
        if current != expected_norm {
            return Ok(false);
        }
        match next.filter(|s| !s.is_empty()) {
            Some(text) => {
                guard.insert(slot, text.to_owned());
            }
            None => {
                guard.remove(&slot);
            }
        }
        Ok(true)
    }
}

/// Native filesystem-backed [`CommandJournalStoragePort`] using hashed filenames,
/// atomic temp-file + `sync_all` + `rename`, cross-instance OS file locking (`File::lock`),
/// and linearizable CAS.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
pub struct JsonDirJournalStoragePort {
    root: std::path::PathBuf,
    ordinary_file_override: Option<std::path::PathBuf>,
    io_lock: Mutex<()>,
}

#[cfg(not(target_arch = "wasm32"))]
impl JsonDirJournalStoragePort {
    pub fn new(root: impl Into<std::path::PathBuf>) -> Self {
        Self {
            root: root.into(),
            ordinary_file_override: None,
            io_lock: Mutex::new(()),
        }
    }

    /// Construct a directory-backed journal port whose `JOURNAL_NS_ORDINARY` slot maps to
    /// an explicit file path (unifying `TroveUiApp`'s `command_store_path` with its
    /// `DualClassCommandJournal` under one cross-instance OS lock).
    pub fn with_ordinary_file(
        root: impl Into<std::path::PathBuf>,
        ordinary_file: impl Into<std::path::PathBuf>,
    ) -> Self {
        Self {
            root: root.into(),
            ordinary_file_override: Some(ordinary_file.into()),
            io_lock: Mutex::new(()),
        }
    }

    fn lock_storage(&self) -> Result<std::fs::File, UiError> {
        std::fs::create_dir_all(&self.root).map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("failed to create command journal directory: {err}"),
            )
        })?;
        let lock_path = self.root.join(".journal.lock");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|err| {
                UiError::new(
                    UiErrorCode::Internal,
                    format!("failed to open command journal lockfile: {err}"),
                )
            })?;
        file.lock().map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("failed to lock command journal storage: {err}"),
            )
        })?;
        Ok(file)
    }

    fn file_path(&self, namespace: &str, key: &str) -> std::path::PathBuf {
        if namespace == JOURNAL_NS_ORDINARY
            && let Some(override_path) = &self.ordinary_file_override
        {
            return override_path.clone();
        }
        let digest = blake3::hash(format!("{namespace}\0{key}").as_bytes()).to_hex();
        let safe_ns: String = namespace
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
            .take(32)
            .collect();
        let prefix = if safe_ns.is_empty() { "slot" } else { &safe_ns };
        self.root.join(format!("{prefix}-{digest}.json"))
    }

    fn read_unlocked(&self, path: &std::path::Path) -> Result<Option<String>, UiError> {
        if !path.exists() {
            return Ok(None);
        }
        let text = std::fs::read_to_string(path).map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("failed to read command journal slot: {err}"),
            )
        })?;
        if text.is_empty() {
            Ok(None)
        } else {
            Ok(Some(text))
        }
    }

    fn write_unlocked(&self, path: &std::path::Path, payload: Option<&str>) -> Result<(), UiError> {
        use std::io::Write;
        match payload.filter(|s| !s.is_empty()) {
            None => {
                if path.exists() {
                    std::fs::remove_file(path).map_err(|err| {
                        UiError::new(
                            UiErrorCode::Internal,
                            format!("failed to remove empty command journal slot: {err}"),
                        )
                    })?;
                }
                Ok(())
            }
            Some(text) => {
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).map_err(|err| {
                        UiError::new(
                            UiErrorCode::Internal,
                            format!("failed to create command journal directory: {err}"),
                        )
                    })?;
                }
                let file_name = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("journal.json");
                let tmp = path.with_file_name(format!(".{file_name}.{}.tmp", uuid::Uuid::now_v7()));
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&tmp)
                    .map_err(|err| {
                        UiError::new(
                            UiErrorCode::Internal,
                            format!("failed to create temporary journal file: {err}"),
                        )
                    })?;
                let write_res = file
                    .write_all(text.as_bytes())
                    .and_then(|_| file.sync_all());
                drop(file);
                if let Err(err) = write_res {
                    let _ = std::fs::remove_file(&tmp);
                    return Err(UiError::new(
                        UiErrorCode::Internal,
                        format!("failed to sync temporary journal file: {err}"),
                    ));
                }
                std::fs::rename(&tmp, path).map_err(|err| {
                    let _ = std::fs::remove_file(&tmp);
                    UiError::new(
                        UiErrorCode::Internal,
                        format!("failed to atomically replace command journal file: {err}"),
                    )
                })
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl CommandJournalStoragePort for JsonDirJournalStoragePort {
    fn load(&self, namespace: &str, key: &str) -> Result<Option<String>, UiError> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let path = self.file_path(namespace, key);
        if !self.root.exists() && !path.exists() {
            return Ok(None);
        }
        let _file_lock = self.lock_storage()?;
        self.read_unlocked(&path)
    }

    fn save(&self, namespace: &str, key: &str, payload: Option<&str>) -> Result<(), UiError> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let _file_lock = self.lock_storage()?;
        let path = self.file_path(namespace, key);
        self.write_unlocked(&path, payload)
    }

    fn compare_and_swap(
        &self,
        namespace: &str,
        key: &str,
        expected: Option<&str>,
        next: Option<&str>,
    ) -> Result<bool, UiError> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let _file_lock = self.lock_storage()?;
        let path = self.file_path(namespace, key);
        let current = self.read_unlocked(&path)?;
        let expected_norm = expected.filter(|s| !s.is_empty());
        if current.as_deref() != expected_norm {
            return Ok(false);
        }
        self.write_unlocked(&path, next)?;
        Ok(true)
    }
}

/// Lifecycle state stored for an ordinary command in [`DualClassCommandJournal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JournalCommandStatus {
    Queued,
    Pending,
    UnknownAwaitingReconcile,
}

/// One ordinary command entry (rating, undo, or frozen write target) stored in the
/// unified Rust dual-class command journal (replaces Web `PersistedCommandEntry`, Sink 10a).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrdinaryJournalEntry {
    pub command_id: String,
    pub workspace_id: String,
    pub category: ActionCategory,
    pub action_key: String,
    pub target_entity_id: String,
    pub frozen: FrozenActionTarget,
    pub idempotent_reconcilable: bool,
    pub created_at_ms: u64,
    pub status: JournalCommandStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_intent: Option<ActionIntent>,
}

impl OrdinaryJournalEntry {
    fn from_record(
        workspace_id: &str,
        rec: &ActionRecord,
        status: JournalCommandStatus,
        replay_intent: Option<ActionIntent>,
    ) -> Self {
        Self {
            command_id: rec.command_id.clone(),
            workspace_id: workspace_id.to_owned(),
            category: rec.category,
            action_key: rec.action_key.clone(),
            target_entity_id: rec.target_entity_id.clone(),
            frozen: rec.frozen.clone(),
            idempotent_reconcilable: rec.idempotent_reconcilable,
            created_at_ms: rec.created_at_ms,
            status,
            replay_intent,
        }
    }

    pub fn matches_record(&self, record: &ActionRecord) -> bool {
        self.command_id == record.command_id
            && self.target_entity_id == record.target_entity_id
            && self.category == record.category
            && self.action_key == record.action_key
    }

    pub fn to_persisted_pending(&self) -> PersistedPendingCommand {
        PersistedPendingCommand {
            command_id: self.command_id.clone(),
            category: self.category,
            action_key: self.action_key.clone(),
            target_entity_id: self.target_entity_id.clone(),
            frozen: self.frozen.clone(),
            idempotent_reconcilable: self.idempotent_reconcilable,
            created_at_ms: self.created_at_ms,
        }
    }
}

/// Serializable envelope for a Save-As ledger checkpoint stored under `(JOURNAL_NS_SAVE_AS, library_identity)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveAsJournalEnvelope {
    pub version: u32,
    pub library_identity: String,
    pub entries: Vec<(PendingSaveAsKey, PendingSaveAsCommand)>,
}

impl SaveAsJournalEnvelope {
    pub const CURRENT_VERSION: u32 = 1;

    pub fn from_ledger(library_identity: impl Into<String>, ledger: &PendingSaveAsLedger) -> Self {
        Self {
            version: Self::CURRENT_VERSION,
            library_identity: library_identity.into(),
            entries: ledger.all_pending(),
        }
    }

    pub fn into_ledger(self) -> PendingSaveAsLedger {
        let ledger = PendingSaveAsLedger::new();
        for (key, cmd) in self.entries {
            ledger.record(key, cmd);
        }
        ledger
    }
}

/// Opaque, single-use CAS checkpoint ticket handle returned by
/// [`DualClassCommandJournal::prepare_save_as_checkpoint`].
///
/// The authoritative prior snapshot and single-entry transition live exclusively inside
/// Rust's `DualClassCommandJournal`; callers cannot supply or tamper with ledger envelopes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveAsCheckpointTicket {
    pub token: String,
    pub library_identity: String,
    pub key: PendingSaveAsKey,
    pub command: PendingSaveAsCommand,
}

#[derive(Clone, Debug)]
struct PreparedSaveAsTicket {
    library_identity: String,
    key: PendingSaveAsKey,
    command: PendingSaveAsCommand,
    expected_prior_json: Option<String>,
}

const MAX_ORDINARY_CAS_ATTEMPTS: usize = 16;

#[derive(Default)]
struct JournalSession {
    // A Web host must flush its registration to IndexedDB before dispatching.
    // Only this live journal can hand that specific registration to its writer.
    prepared_ratings: BTreeMap<(String, String), ActionIntent>,
}

/// Unified Rust dual-class command journal covering BOTH Save-As ledger checkpoints
/// AND ordinary `ActionCenter` commands over one portable [`CommandJournalStoragePort`].
#[derive(Clone)]
pub struct DualClassCommandJournal {
    storage: Arc<dyn CommandJournalStoragePort>,
    serialize_lock: Arc<Mutex<JournalSession>>,
    pending_tickets: Arc<Mutex<BTreeMap<String, PreparedSaveAsTicket>>>,
}

impl DualClassCommandJournal {
    pub fn new(storage: Arc<dyn CommandJournalStoragePort>) -> Self {
        Self {
            storage,
            serialize_lock: Arc::default(),
            pending_tickets: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn in_memory() -> Self {
        Self::new(Arc::new(InMemoryJournalStoragePort::new()))
    }

    pub fn storage(&self) -> &Arc<dyn CommandJournalStoragePort> {
        &self.storage
    }

    // ---- Class B: Ordinary Commands (Rating / Undo / Frozen Write Targets) ----

    /// Load all persisted ordinary command entries for `workspace_id`.
    pub fn load_ordinary(&self, workspace_id: &str) -> Result<Vec<OrdinaryJournalEntry>, UiError> {
        let _guard = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (_, entries) = self.load_ordinary_raw_unlocked(workspace_id)?;
        Ok(entries)
    }

    fn load_ordinary_raw_unlocked(
        &self,
        workspace_id: &str,
    ) -> Result<(Option<String>, Vec<OrdinaryJournalEntry>), UiError> {
        let Some(raw) = self.storage.load(JOURNAL_NS_ORDINARY, workspace_id)? else {
            return Ok((None, Vec::new()));
        };
        let entries: Vec<OrdinaryJournalEntry> = serde_json::from_str(&raw).map_err(|err| {
            UiError::invalid_argument(format!("corrupt ordinary command journal JSON: {err}"))
        })?;
        Ok((Some(raw), entries))
    }

    fn cas_update_ordinary_unlocked<T, F>(
        &self,
        workspace_id: &str,
        mut mutate: F,
    ) -> Result<T, UiError>
    where
        F: FnMut(&mut Vec<OrdinaryJournalEntry>) -> Result<(bool, T), UiError>,
    {
        for _ in 0..MAX_ORDINARY_CAS_ATTEMPTS {
            let (prior_raw, mut current) = self.load_ordinary_raw_unlocked(workspace_id)?;
            let (changed, output) = mutate(&mut current)?;
            if !changed {
                return Ok(output);
            }
            let next_json = if current.is_empty() {
                None
            } else {
                Some(serde_json::to_string(&current).map_err(|err| {
                    UiError::new(
                        UiErrorCode::Internal,
                        format!("failed to serialize ordinary command journal: {err}"),
                    )
                })?)
            };
            if self.storage.compare_and_swap(
                JOURNAL_NS_ORDINARY,
                workspace_id,
                prior_raw.as_deref(),
                next_json.as_deref(),
            )? {
                return Ok(output);
            }
        }
        Err(UiError::new(
            UiErrorCode::Conflict,
            "ordinary command journal changed concurrently during CAS update",
        ))
    }

    /// Record a new pending ordinary command atomically via CAS. Rejects duplicate
    /// `command_id` with `UiErrorCode::Conflict` so lost receipts cannot be overwritten.
    pub fn record_ordinary_pending(&self, mut entry: OrdinaryJournalEntry) -> Result<(), UiError> {
        if entry.command_id.trim().is_empty() || entry.workspace_id.trim().is_empty() {
            return Err(UiError::invalid_argument(
                "command_id and workspace_id must not be empty",
            ));
        }
        // Web flushes before dispatch. Store the same tagged patch as ActionCenter
        // while keeping the original intent separate for the one live claim.
        let input = match &entry.replay_intent {
            Some(ActionIntent::RateWork { .. }) => Some(&mut entry.frozen.params),
            Some(ActionIntent::DispatchUndo { .. }) => entry.frozen.params.get_mut("patch"),
            _ => None,
        };
        if let Some(params) = input {
            let input: crate::action_center::WorkRatingInput =
                serde_json::from_value(params.clone()).map_err(|err| {
                    UiError::invalid_argument(format!("invalid rating input: {err}"))
                })?;
            *params = serde_json::json!(input.to_rating_patch()?);
        }
        let mut session = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let workspace_id = entry.workspace_id.clone();
        self.cas_update_ordinary_unlocked(&workspace_id, |current| {
            if current
                .iter()
                .any(|item| item.command_id == entry.command_id)
            {
                return Err(UiError::new(
                    UiErrorCode::Conflict,
                    format!(
                        "command `{}` is already awaiting its original receipt",
                        entry.command_id
                    ),
                ));
            }
            current.push(entry.clone());
            Ok((true, ()))
        })?;
        if let Some(intent @ (ActionIntent::RateWork { .. } | ActionIntent::DispatchUndo { .. })) =
            entry.replay_intent
            && entry.status == JournalCommandStatus::Pending
        {
            session
                .prepared_ratings
                .insert((workspace_id, entry.command_id), intent);
        }
        Ok(())
    }

    /// Claim a matching, already flushed rating exactly once, or checkpoint a
    /// rating sent directly to Rust. A reopened journal has no live claims.
    pub fn checkpoint_rating(
        &self,
        workspace_id: &str,
        snapshot: &ActionCenterSnapshot,
        work: &ActionWork,
    ) -> Result<(), UiError> {
        let ActionWork::ExecuteWorkRating {
            command_id,
            work_id,
            patch,
            expected_version,
        } = work
        else {
            return Err(UiError::invalid_argument("expected rating work"));
        };
        let mut session = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let key = (workspace_id.to_owned(), command_id.clone());
        let prepared = session.prepared_ratings.remove(&key);
        // Persist only the active command. A snapshot can also contain queued writes
        // and commands owned by other journal claims.
        let record = snapshot
            .commands
            .get(command_id)
            .filter(|rec| {
                rec.command_id == *command_id
                    && rec.category == ActionCategory::WorkWrite
                    && matches!(rec.status, CommandStatus::Pending)
                    && snapshot.active_by_entity.get(work_id) == Some(command_id)
                    && rec.target_entity_id == *work_id
                    && rec.frozen.target_entity_id == *work_id
                    && rec.frozen.expected_version == *expected_version
                    && parse_rating_patch_from_params(&rec.frozen.params).ok() == Some(*patch)
            })
            .ok_or_else(|| {
                UiError::new(
                    UiErrorCode::Conflict,
                    "rating work does not match the active command",
                )
            })?;
        let Some(intent) = prepared else {
            drop(session);
            return self.record_ordinary_pending(OrdinaryJournalEntry::from_record(
                workspace_id,
                record,
                JournalCommandStatus::Pending,
                None,
            ));
        };
        let (_, current) = self.load_ordinary_raw_unlocked(workspace_id)?;
        use trove_core::library::catalog::projection::RatingPatch;
        let matches_intent = match &intent {
            ActionIntent::RateWork {
                command_id: prepared_id,
                work_id: prepared_work,
                expected_version: prepared_version,
                input,
                ..
            } => {
                matches!(record.action_key.as_str(), "work.rate" | "work.clearRating")
                    && prepared_id == command_id
                    && prepared_work == work_id
                    && prepared_version == expected_version
                    && input.to_rating_patch().ok() == Some(*patch)
            }
            ActionIntent::DispatchUndo {
                new_command_id,
                undo_token,
            } => {
                let restore = undo_token
                    .restore_rating100
                    .map_or(RatingPatch::Clear, |value| RatingPatch::Set { value });
                record.action_key == "work.undo_rating"
                    && new_command_id == command_id
                    && !undo_token.original_command_id.trim().is_empty()
                    && !undo_token.confirmed_version.is_empty()
                    && undo_token.original_command_id != *new_command_id
                    && record.undo_of_command_id.as_ref() == Some(&undo_token.original_command_id)
                    && undo_token.work_id == *work_id
                    && Some(&undo_token.confirmed_version) == expected_version.as_ref()
                    && *patch == restore
            }
            _ => false,
        };
        if matches_intent
            && current.iter().any(|stored| {
                stored.workspace_id == workspace_id
                    && stored.matches_record(record)
                    && stored.frozen == record.frozen
                    && stored.idempotent_reconcilable == record.idempotent_reconcilable
                    && stored.status != JournalCommandStatus::UnknownAwaitingReconcile
                    && stored.replay_intent.as_ref() == Some(&intent)
            })
        {
            return Ok(());
        }
        Err(UiError::new(
            UiErrorCode::Conflict,
            "rating checkpoint does not match the prepared command",
        ))
    }

    /// Transition all unresolved ordinary entries in `workspace_id` to
    /// `UnknownAwaitingReconcile` atomically via CAS.
    pub fn mark_all_ordinary_unknown(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<OrdinaryJournalEntry>, UiError> {
        let mut session = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        session
            .prepared_ratings
            .retain(|(ws, _), _| ws != workspace_id);
        self.cas_update_ordinary_unlocked(workspace_id, |current| {
            if current.is_empty() {
                return Ok((false, Vec::new()));
            }
            let mut changed = false;
            for item in current.iter_mut() {
                if item.status != JournalCommandStatus::UnknownAwaitingReconcile {
                    item.status = JournalCommandStatus::UnknownAwaitingReconcile;
                    changed = true;
                }
            }
            Ok((changed, current.clone()))
        })
    }

    /// Remove settled `command_ids` from `workspace_id`'s ordinary journal atomically via CAS.
    pub fn remove_ordinary_commands(
        &self,
        workspace_id: &str,
        command_ids: &[String],
    ) -> Result<usize, UiError> {
        if command_ids.is_empty() {
            return Ok(0);
        }
        let mut session = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        session
            .prepared_ratings
            .retain(|(ws, id), _| ws != workspace_id || !command_ids.contains(id));
        self.cas_update_ordinary_unlocked(workspace_id, |current| {
            let before = current.len();
            current.retain(|item| !command_ids.iter().any(|id| id == &item.command_id));
            let removed = before.saturating_sub(current.len());
            Ok((removed > 0, removed))
        })
    }

    /// Synchronize the durable ordinary journal against a live `ActionCenterSnapshot` via CAS.
    /// Settled (`Succeeded` / `Failed`) commands present in `snapshot` are pruned; unrelated
    /// entries from other handles are preserved; conflicting command identities fail with `Conflict`.
    pub fn sync_from_action_snapshot(
        &self,
        workspace_id: &str,
        snapshot: &ActionCenterSnapshot,
    ) -> Result<Vec<OrdinaryJournalEntry>, UiError> {
        let mut session = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for record in snapshot.commands.values() {
            if !matches!(
                record.status,
                CommandStatus::Pending | CommandStatus::Queued
            ) {
                session
                    .prepared_ratings
                    .remove(&(workspace_id.to_owned(), record.command_id.clone()));
            }
        }
        self.cas_update_ordinary_unlocked(workspace_id, |current| {
            let mut by_id: BTreeMap<String, OrdinaryJournalEntry> = current
                .drain(..)
                .map(|entry| (entry.command_id.clone(), entry))
                .collect();
            let mut changed = false;

            for rec in snapshot.commands.values() {
                if let Some(existing) = by_id.get(&rec.command_id)
                    && !existing.matches_record(rec)
                {
                    return Err(UiError::new(
                        UiErrorCode::Conflict,
                        format!(
                            "command `{}` identity conflicts with existing durable journal entry",
                            rec.command_id
                        ),
                    ));
                }
                match &rec.status {
                    CommandStatus::Succeeded { .. } | CommandStatus::Failed { .. } => {
                        if by_id.remove(&rec.command_id).is_some() {
                            changed = true;
                        }
                    }
                    CommandStatus::Queued
                    | CommandStatus::Pending
                    | CommandStatus::UnknownAwaitingReconcile { .. } => {
                        let status = match &rec.status {
                            CommandStatus::Queued => JournalCommandStatus::Queued,
                            CommandStatus::Pending => JournalCommandStatus::Pending,
                            CommandStatus::UnknownAwaitingReconcile { .. } => {
                                JournalCommandStatus::UnknownAwaitingReconcile
                            }
                            _ => unreachable!(),
                        };
                        let replay_intent = by_id
                            .get(&rec.command_id)
                            .and_then(|existing| existing.replay_intent.clone());
                        let updated = OrdinaryJournalEntry::from_record(
                            workspace_id,
                            rec,
                            status,
                            replay_intent,
                        );
                        if by_id.get(&rec.command_id) != Some(&updated) {
                            by_id.insert(rec.command_id.clone(), updated);
                            changed = true;
                        }
                    }
                }
            }

            *current = by_id.into_values().collect();
            Ok((changed, current.clone()))
        })
    }

    /// Hydrate a fresh `ActionCenter` from persisted ordinary commands for `workspace_id`,
    /// restoring every unresolved entry as `UnknownAwaitingReconcile` with its per-entity
    /// barrier active so new clicks cannot race ahead of lost-receipt reconciliation.
    pub fn hydrate_action_center(&self, workspace_id: &str) -> Result<ActionCenter, UiError> {
        let entries = self.load_ordinary(workspace_id)?;
        let pending: Vec<PersistedPendingCommand> = entries
            .iter()
            .map(OrdinaryJournalEntry::to_persisted_pending)
            .collect();
        Ok(ActionCenter::from_persisted(pending))
    }

    /// Build a workspace-scoped [`CommandPersistenceStore`] adapter backed by this journal.
    pub fn workspace_command_store(
        &self,
        workspace_id: impl Into<String>,
    ) -> WorkspaceJournalStore {
        WorkspaceJournalStore {
            journal: self.clone(),
            workspace_id: workspace_id.into(),
            observed_command_ids: Arc::new(Mutex::new(BTreeSet::new())),
        }
    }

    // ---- Class A: Save-As Ledger with Opaque Single-Use Atomic CAS Checkpoints ----

    fn load_save_as_raw_unlocked(
        &self,
        library_identity: &str,
    ) -> Result<(Option<String>, PendingSaveAsLedger), UiError> {
        let Some(raw) = self.storage.load(JOURNAL_NS_SAVE_AS, library_identity)? else {
            return Ok((None, PendingSaveAsLedger::new()));
        };
        let env: SaveAsJournalEnvelope = serde_json::from_str(&raw).map_err(|err| {
            UiError::invalid_argument(format!("corrupt save-as ledger JSON: {err}"))
        })?;
        if env.library_identity != library_identity {
            return Err(UiError::failed_precondition(
                "save-as ledger library_identity mismatch",
            ));
        }
        Ok((Some(raw), env.into_ledger()))
    }

    /// Load the durable `PendingSaveAsLedger` for `library_identity`.
    pub fn load_save_as_ledger(
        &self,
        library_identity: &str,
    ) -> Result<PendingSaveAsLedger, UiError> {
        let _guard = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (_, ledger) = self.load_save_as_raw_unlocked(library_identity)?;
        Ok(ledger)
    }

    /// Prepare an opaque, single-use Rust-owned CAS checkpoint ticket BEFORE transmitting
    /// any remote write. Rejects BOTH an occupied `PendingSaveAsKey` AND a duplicate
    /// `command_id` (or duplicate ticket token) with `UiErrorCode::Conflict`.
    pub fn prepare_save_as_checkpoint(
        &self,
        library_identity: &str,
        token: impl Into<String>,
        key: PendingSaveAsKey,
        command: PendingSaveAsCommand,
    ) -> Result<SaveAsCheckpointTicket, UiError> {
        let token = token.into();
        if library_identity.trim().is_empty()
            || command.command_id.trim().is_empty()
            || token.trim().is_empty()
        {
            return Err(UiError::invalid_argument(
                "library_identity, token, and save-as command_id must not be empty",
            ));
        }
        let _guard = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (expected_prior_json, ledger) = self.load_save_as_raw_unlocked(library_identity)?;
        if let Some(existing) = ledger.get(&key) {
            return Err(UiError::new(
                UiErrorCode::Conflict,
                format!(
                    "save-as scope already has pending command `{}` awaiting reconciliation",
                    existing.command_id
                ),
            ));
        }
        if ledger
            .all_pending()
            .iter()
            .any(|(_, existing)| existing.command_id == command.command_id)
        {
            return Err(UiError::new(
                UiErrorCode::Conflict,
                format!(
                    "save-as command `{}` is already persisted awaiting reconciliation",
                    command.command_id
                ),
            ));
        }
        {
            let mut tickets = self
                .pending_tickets
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if tickets.contains_key(&token) {
                return Err(UiError::new(
                    UiErrorCode::Conflict,
                    format!("save-as checkpoint token `{token}` is already pending"),
                ));
            }
            tickets.insert(
                token.clone(),
                PreparedSaveAsTicket {
                    library_identity: library_identity.to_owned(),
                    key: key.clone(),
                    command: command.clone(),
                    expected_prior_json,
                },
            );
        }
        Ok(SaveAsCheckpointTicket {
            token,
            library_identity: library_identity.to_owned(),
            key,
            command,
        })
    }

    fn commit_prepared_ticket_unlocked(
        &self,
        prepared: PreparedSaveAsTicket,
    ) -> Result<(), UiError> {
        let (current_raw, ledger) = self.load_save_as_raw_unlocked(&prepared.library_identity)?;
        if current_raw != prepared.expected_prior_json {
            return Err(UiError::new(
                UiErrorCode::Conflict,
                "save-as ledger changed concurrently during CAS checkpoint commit",
            ));
        }
        if let Some(existing) = ledger.get(&prepared.key) {
            return Err(UiError::new(
                UiErrorCode::Conflict,
                format!(
                    "save-as scope already has pending command `{}` awaiting reconciliation",
                    existing.command_id
                ),
            ));
        }
        if ledger
            .all_pending()
            .iter()
            .any(|(_, existing)| existing.command_id == prepared.command.command_id)
        {
            return Err(UiError::new(
                UiErrorCode::Conflict,
                format!(
                    "save-as command `{}` is already persisted awaiting reconciliation",
                    prepared.command.command_id
                ),
            ));
        }
        ledger.record(prepared.key, prepared.command);
        let next_env = SaveAsJournalEnvelope::from_ledger(&prepared.library_identity, &ledger);
        let next_envelope_json = serde_json::to_string(&next_env).map_err(|err| {
            UiError::new(
                UiErrorCode::Internal,
                format!("failed to serialize save-as ledger envelope: {err}"),
            )
        })?;
        let swapped = self.storage.compare_and_swap(
            JOURNAL_NS_SAVE_AS,
            &prepared.library_identity,
            prepared.expected_prior_json.as_deref(),
            Some(&next_envelope_json),
        )?;
        if !swapped {
            return Err(UiError::new(
                UiErrorCode::Conflict,
                "save-as ledger changed concurrently during CAS checkpoint commit",
            ));
        }
        Ok(())
    }

    /// Atomically commit a previously prepared single-use Save-As checkpoint ticket via CAS.
    /// Recomputes and validates the exact permissible single-entry transition inside Rust;
    /// forged, tampered, reused, or stale tickets are rejected fail-closed.
    pub fn commit_save_as_checkpoint(
        &self,
        ticket: &SaveAsCheckpointTicket,
    ) -> Result<(), UiError> {
        let _guard = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prepared = self
            .pending_tickets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&ticket.token)
            .ok_or_else(|| {
                UiError::not_found(format!(
                    "unknown or already-consumed save-as checkpoint token `{}`",
                    ticket.token
                ))
            })?;
        if ticket.library_identity != prepared.library_identity
            || ticket.key != prepared.key
            || ticket.command != prepared.command
        {
            return Err(UiError::invalid_argument(
                "save-as checkpoint ticket does not match Rust-prepared transition",
            ));
        }
        self.commit_prepared_ticket_unlocked(prepared)
    }

    /// Atomically commit a previously prepared single-use Save-As checkpoint strictly by
    /// its opaque Rust-issued `token`.
    pub fn commit_save_as_checkpoint_by_token(&self, token: &str) -> Result<(), UiError> {
        let _guard = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prepared = self
            .pending_tickets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(token)
            .ok_or_else(|| {
                UiError::not_found(format!(
                    "unknown or already-consumed save-as checkpoint token `{token}`"
                ))
            })?;
        self.commit_prepared_ticket_unlocked(prepared)
    }

    /// Clear a settled Save-As command strictly by matching `(key, command_id)` via CAS.
    pub fn settle_save_as_command(
        &self,
        library_identity: &str,
        key: &PendingSaveAsKey,
        command_id: &str,
    ) -> Result<bool, UiError> {
        let _guard = self
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (Some(prior_raw), ledger) = self.load_save_as_raw_unlocked(library_identity)? else {
            return Ok(false);
        };
        let matches_cmd = ledger
            .get(key)
            .is_some_and(|existing| existing.command_id == command_id);
        if !matches_cmd {
            return Ok(false);
        }
        let _ = ledger.clear(key);
        let next_json = if ledger.all_pending().is_empty() {
            None
        } else {
            Some(
                serde_json::to_string(&SaveAsJournalEnvelope::from_ledger(
                    library_identity,
                    &ledger,
                ))
                .map_err(|err| {
                    UiError::new(
                        UiErrorCode::Internal,
                        format!("failed to serialize save-as ledger: {err}"),
                    )
                })?,
            )
        };
        let swapped = self.storage.compare_and_swap(
            JOURNAL_NS_SAVE_AS,
            library_identity,
            Some(&prior_raw),
            next_json.as_deref(),
        )?;
        if !swapped {
            return Err(UiError::new(
                UiErrorCode::Conflict,
                "save-as ledger changed concurrently during settle",
            ));
        }
        Ok(true)
    }

    /// Look up an unresolved Save-As entry by its original `command_id` across `library_identity`
    /// for lost-receipt recovery after restart (Sink 10a).
    pub fn find_save_as_by_command_id(
        &self,
        library_identity: &str,
        command_id: &str,
    ) -> Result<Option<(PendingSaveAsKey, PendingSaveAsCommand)>, UiError> {
        let ledger = self.load_save_as_ledger(library_identity)?;
        Ok(ledger
            .all_pending()
            .into_iter()
            .find(|(_, cmd)| cmd.command_id == command_id))
    }
}

/// Adapter exposing one workspace inside [`DualClassCommandJournal`] as an
/// `ActionCenter` [`CommandPersistenceStore`]. Uses CAS updates and preserves unrelated
/// concurrent ordinary entries written by other journal handles.
#[derive(Clone)]
pub struct WorkspaceJournalStore {
    journal: DualClassCommandJournal,
    workspace_id: String,
    observed_command_ids: Arc<Mutex<BTreeSet<String>>>,
}

impl CommandPersistenceStore for WorkspaceJournalStore {
    fn load_unresolved(&self) -> Result<Vec<PersistedPendingCommand>, UiError> {
        let entries = self.journal.load_ordinary(&self.workspace_id)?;
        {
            let mut observed = self
                .observed_command_ids
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for entry in &entries {
                observed.insert(entry.command_id.clone());
            }
        }
        Ok(entries
            .into_iter()
            .map(|entry| entry.to_persisted_pending())
            .collect())
    }

    fn save_unresolved(&self, commands: &[PersistedPendingCommand]) -> Result<(), UiError> {
        let _guard = self
            .journal
            .serialize_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let incoming_ids: BTreeSet<String> =
            commands.iter().map(|c| c.command_id.clone()).collect();
        let observed_snapshot = self
            .observed_command_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();

        self.journal
            .cas_update_ordinary_unlocked(&self.workspace_id, |current| {
                let mut by_id: BTreeMap<String, OrdinaryJournalEntry> = current
                    .drain(..)
                    .map(|entry| (entry.command_id.clone(), entry))
                    .collect();
                let mut changed = false;

                // Prune ONLY entries that this ActionCenter previously observed and has now settled;
                // preserve unrelated concurrent entries recorded by other handles!
                let to_remove: Vec<String> = by_id
                    .keys()
                    .filter(|id| observed_snapshot.contains(*id) && !incoming_ids.contains(*id))
                    .cloned()
                    .collect();
                for id in to_remove {
                    if by_id.remove(&id).is_some() {
                        changed = true;
                    }
                }

                for cmd in commands {
                    if let Some(existing) = by_id.get(&cmd.command_id)
                        && (existing.target_entity_id != cmd.target_entity_id
                            || existing.category != cmd.category
                            || existing.action_key != cmd.action_key)
                    {
                        return Err(UiError::new(
                            UiErrorCode::Conflict,
                            format!(
                                "command `{}` identity conflicts with existing durable journal entry",
                                cmd.command_id
                            ),
                        ));
                    }
                    let replay_intent = by_id
                        .get(&cmd.command_id)
                        .and_then(|e| e.replay_intent.clone());
                    let entry = OrdinaryJournalEntry {
                        command_id: cmd.command_id.clone(),
                        workspace_id: self.workspace_id.clone(),
                        category: cmd.category,
                        action_key: cmd.action_key.clone(),
                        target_entity_id: cmd.target_entity_id.clone(),
                        frozen: cmd.frozen.clone(),
                        idempotent_reconcilable: cmd.idempotent_reconcilable,
                        created_at_ms: cmd.created_at_ms,
                        status: JournalCommandStatus::UnknownAwaitingReconcile,
                        replay_intent,
                    };
                    if by_id.get(&cmd.command_id) != Some(&entry) {
                        by_id.insert(cmd.command_id.clone(), entry);
                        changed = true;
                    }
                }

                *current = by_id.into_values().collect();
                Ok((changed, ()))
            })?;

        let mut observed = self
            .observed_command_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        observed.retain(|id| incoming_ids.contains(id));
        observed.extend(incoming_ids);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::action_center::{ActionIntent, ActionReply, CommandReceipt, ReconcileOutcome};
    use rust_state::{Effect, Store};
    use trove_core::ItemPeerVersion;
    use trove_core::library::views::presets::app_builtin_views;

    fn rating_intent(id: &str) -> ActionIntent {
        ActionIntent::RateWork {
            command_id: id.into(),
            work_id: "work".into(),
            binding_id: Some("pane".into()),
            expected_version: Some(vec![ItemPeerVersion {
                peer_id: 19,
                counter: 5,
            }]),
            previous_rating100: Some(79),
            input: crate::WorkRatingInput::Stars { stars: 4 },
            active_filter_may_exclude: true,
        }
    }

    fn undo_intent(id: &str, value: Option<i64>) -> ActionIntent {
        ActionIntent::DispatchUndo {
            new_command_id: id.into(),
            undo_token: crate::UndoToken {
                work_id: "work".into(),
                restore_rating100: value,
                confirmed_version: vec![ItemPeerVersion {
                    peer_id: 19,
                    counter: 5,
                }],
                original_command_id: "original".into(),
                retain_playback: true,
            },
        }
    }

    #[test]
    fn rating_checkpoint_restores_only_the_executing_command_and_drains_unknown_undo() {
        use trove_core::library::catalog::projection::RatingPatch;
        let mut clear = rating_intent("write");
        if let ActionIntent::RateWork { input, .. } = &mut clear {
            *input = crate::WorkRatingInput::Clear;
        }
        for (intent, key, patch) in [
            (clear, "work.clearRating", RatingPatch::Clear),
            (
                rating_intent("write"),
                "work.rate",
                RatingPatch::Set { value: 80 },
            ),
            (
                undo_intent("write", None),
                "work.undo_rating",
                RatingPatch::Clear,
            ),
            (
                undo_intent("write", Some(79)),
                "work.undo_rating",
                RatingPatch::Set { value: 79 },
            ),
        ] {
            let storage = Arc::new(InMemoryJournalStoragePort::new());
            let journal = DualClassCommandJournal::new(storage.clone());
            let mut center = Store::new(ActionCenter::new());
            let first = center.send(intent);
            let [Effect::Run { work, .. }] = first.step.effects.as_slice() else {
                panic!("expected a rating write");
            };
            let mut next = rating_intent("queued");
            if let ActionIntent::RateWork { input, .. } = &mut next {
                *input = crate::WorkRatingInput::Exact { rating100: 37 };
            }
            let queued = center.send(next);
            assert!(matches!(
                queued.view.commands["queued"].status,
                CommandStatus::Queued
            ));
            journal.checkpoint_rating("ws", &queued.view, work).unwrap();
            let saved = journal.load_ordinary("ws").unwrap();
            assert_eq!(saved.len(), 1);
            assert_eq!(saved[0].action_key, key);
            assert_eq!(saved[0].frozen, first.view.commands["write"].frozen);
            assert!(saved[0].replay_intent.is_none());

            // Crash before settlement: the first lookup must use the original patch and ID.
            let reopened = DualClassCommandJournal::new(storage);
            let store = reopened.workspace_command_store("ws");
            let mut restored = Store::new(ActionCenter::from_persisted(
                store.load_unresolved().unwrap(),
            ));
            let lookup = restored.send(ActionIntent::ReconcilePending);
            let [
                Effect::Run {
                    work:
                        ActionWork::ReconcileCommand {
                            command_id,
                            action_key,
                            target_entity_id,
                            frozen,
                            ..
                        },
                    ..
                },
            ] = lookup.step.effects.as_slice()
            else {
                panic!("expected one receipt lookup");
            };
            assert_eq!(command_id, "write");
            assert_eq!(target_entity_id, "work");
            assert_eq!(action_key, key);
            assert_eq!(
                parse_rating_patch_from_params(&frozen.params).unwrap(),
                patch
            );
            if key == "work.undo_rating" {
                assert_eq!(
                    restored
                        .state()
                        .get("write")
                        .unwrap()
                        .undo_of_command_id
                        .as_deref(),
                    Some("original")
                );
            }

            // An interrupted original session must also be able to drain the same entry.
            let _ = center.send(ActionIntent::ConnectionInterrupted {
                reason: "offline".into(),
            });
            journal
                .workspace_command_store("ws")
                .save_unresolved(&center.state().unresolved_commands())
                .unwrap();
            assert_eq!(
                journal.load_ordinary("ws").unwrap()[0].status,
                JournalCommandStatus::UnknownAwaitingReconcile
            );
        }
    }

    fn prepare_web_rating(
        journal: &DualClassCommandJournal,
        intent: ActionIntent,
    ) -> (ActionCenterSnapshot, ActionWork) {
        let tx = Store::new(ActionCenter::new()).send(intent.clone());
        let [Effect::Run { work, .. }] = tx.step.effects.as_slice() else {
            panic!("expected one rating write");
        };
        let record = tx.view.commands.values().next().unwrap();
        let mut entry = OrdinaryJournalEntry::from_record(
            "ws",
            record,
            JournalCommandStatus::Pending,
            Some(intent.clone()),
        );
        match intent {
            ActionIntent::RateWork { input, .. } => entry.frozen.params = serde_json::json!(input),
            ActionIntent::DispatchUndo { undo_token, .. } => {
                entry.frozen.params["patch"] = serde_json::json!(
                    undo_token
                        .restore_rating100
                        .map_or(crate::WorkRatingInput::Clear, |rating100| {
                            crate::WorkRatingInput::Exact { rating100 }
                        })
                );
            }
            _ => unreachable!(),
        }
        journal.record_ordinary_pending(entry).unwrap();
        (tx.view, work.clone())
    }

    #[test]
    fn a_prepared_rating_is_bound_to_one_live_writer_and_one_exact_write() {
        use trove_core::library::catalog::projection::RatingPatch;
        let storage = Arc::new(InMemoryJournalStoragePort::new());
        let journal = DualClassCommandJournal::new(storage.clone());
        let (snapshot, work) = prepare_web_rating(&journal, rating_intent("first"));
        let fresh = DualClassCommandJournal::new(storage);
        assert!(fresh.checkpoint_rating("ws", &snapshot, &work).is_err());
        journal
            .clone()
            .checkpoint_rating("ws", &snapshot, &work)
            .unwrap();
        assert!(journal.checkpoint_rating("ws", &snapshot, &work).is_err());
        assert_eq!(journal.load_ordinary("ws").unwrap().len(), 1);
        let (snapshot, mut other) = prepare_web_rating(&journal, rating_intent("other"));
        if let ActionWork::ExecuteWorkRating { work_id, .. } = &mut other {
            *work_id = "unrelated".into();
        }
        assert!(journal.checkpoint_rating("ws", &snapshot, &other).is_err());
        let (snapshot, original) = prepare_web_rating(&journal, rating_intent("wrong-value"));
        let mut wrong = original.clone();
        if let ActionWork::ExecuteWorkRating { patch, .. } = &mut wrong {
            *patch = RatingPatch::Set { value: 60 };
        }
        assert!(journal.checkpoint_rating("ws", &snapshot, &wrong).is_err());
        assert!(
            journal
                .checkpoint_rating("ws", &snapshot, &original)
                .is_err()
        );
        let (snapshot, unknown) = prepare_web_rating(&journal, rating_intent("lost"));
        journal.mark_all_ordinary_unknown("ws").unwrap();
        assert!(
            journal
                .checkpoint_rating("ws", &snapshot, &unknown)
                .is_err()
        );
    }

    #[test]
    fn prepared_undo_checks_the_original_command_version_and_restored_value() {
        let journal = DualClassCommandJournal::new(Arc::new(InMemoryJournalStoragePort::new()));
        for (id, value) in [("undo", None), ("restore", Some(35))] {
            let (snapshot, work) = prepare_web_rating(&journal, undo_intent(id, value));
            journal.checkpoint_rating("ws", &snapshot, &work).unwrap();
            assert!(journal.checkpoint_rating("ws", &snapshot, &work).is_err());
        }
        for id in ["wrong", "value", "version"] {
            let _ = prepare_web_rating(&journal, undo_intent(id, None));
            let mut other = undo_intent(id, None);
            if let ActionIntent::DispatchUndo { undo_token, .. } = &mut other {
                match id {
                    "wrong" => undo_token.original_command_id = "unrelated".into(),
                    "value" => undo_token.restore_rating100 = Some(35),
                    _ => undo_token.confirmed_version[0].counter += 1,
                }
            }
            let tx = Store::new(ActionCenter::new()).send(other);
            let [Effect::Run { work, .. }] = tx.step.effects.as_slice() else {
                panic!("expected an undo write");
            };
            assert!(journal.checkpoint_rating("ws", &tx.view, work).is_err());
        }
    }

    #[test]
    fn dual_class_journal_recovers_ordinary_and_save_as_by_original_command_id() {
        let storage = Arc::new(InMemoryJournalStoragePort::new());
        let journal = DualClassCommandJournal::new(storage.clone());

        // 1. Class B: ordinary rating command with lossless u64 > 2^53 peer_id.
        let large_peer = (1u64 << 55) + 42;
        let frozen = FrozenActionTarget {
            target_entity_id: "work-42".into(),
            binding_id: Some("bind-1".into()),
            expected_version: Some(vec![ItemPeerVersion {
                peer_id: large_peer,
                counter: 7,
            }]),
            params: serde_json::json!({"stars": 5}),
            previous_rating100: Some(60),
            active_filter_may_exclude: true,
        };
        let entry = OrdinaryJournalEntry {
            command_id: "cmd-rating-orig-1".into(),
            workspace_id: "ws-main".into(),
            category: ActionCategory::WorkWrite,
            action_key: "work.rate".into(),
            target_entity_id: "work-42".into(),
            frozen,
            idempotent_reconcilable: true,
            created_at_ms: 1_700_000_000_000,
            status: JournalCommandStatus::Pending,
            replay_intent: None,
        };
        journal
            .record_ordinary_pending(entry.clone())
            .expect("record pending");
        // Duplicate command_id MUST fail with Conflict!
        let dup_err = journal
            .record_ordinary_pending(entry)
            .expect_err("duplicate rejected");
        assert_eq!(dup_err.code, UiErrorCode::Conflict);

        // Simulate restart: hydrate a fresh ActionCenter from the same storage port.
        let restarted = DualClassCommandJournal::new(storage.clone());
        let center = restarted
            .hydrate_action_center("ws-main")
            .expect("hydrate action center");
        let mut store = Store::new(center);
        let rec = store
            .state()
            .get("cmd-rating-orig-1")
            .expect("restored command");
        assert!(matches!(
            rec.status,
            CommandStatus::UnknownAwaitingReconcile { .. }
        ));
        assert_eq!(
            rec.frozen.expected_version.as_ref().unwrap()[0].peer_id,
            large_peer
        );

        // Reconcile strictly by original command_id!
        let tx_rec = store.send(ActionIntent::ReconcilePending);
        let task_id = tx_rec
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run { id, .. } => Some(*id),
                _ => None,
            })
            .expect("reconcile work");
        let tx_done = store.receive(
            task_id,
            ActionReply::Reconciled {
                command_id: "cmd-rating-orig-1".into(),
                outcome: ReconcileOutcome::ConfirmedSucceeded {
                    receipt: Box::new(CommandReceipt {
                        command_id: "cmd-rating-orig-1".into(),
                        confirmed_version: Some(vec![ItemPeerVersion {
                            peer_id: large_peer,
                            counter: 8,
                        }]),
                        new_rating100: Some(100),
                        rating_cleared: false,
                        skipped_locked_fields: Vec::new(),
                        undo_token: None,
                        detail: None,
                    }),
                },
            },
        );
        let remaining = restarted
            .sync_from_action_snapshot("ws-main", &tx_done.view)
            .expect("sync snapshot");
        assert!(remaining.is_empty());

        // 2. Class A: Save-As CAS checkpoint commit + lost-receipt lookup + CAS conflict guard.
        let spec = app_builtin_views().into_iter().next().unwrap().spec;
        let key = PendingSaveAsKey::new("ws-main", Some("recent_imports".into()));
        let save_cmd = PendingSaveAsCommand {
            command_id: "cmd-save-as-1".into(),
            source_item_id: Some("recent_imports".into()),
            new_name: "Saved Copy".into(),
            spec,
            awaiting_reconcile: true,
            reason: None,
        };
        let ticket_a = restarted
            .prepare_save_as_checkpoint("lib-1", "tok-1", key.clone(), save_cmd.clone())
            .expect("prepare ticket a");
        let ticket_b = restarted
            .prepare_save_as_checkpoint("lib-1", "tok-2", key.clone(), save_cmd)
            .expect("prepare racing ticket b");
        restarted
            .commit_save_as_checkpoint(&ticket_a)
            .expect("commit ticket a");
        let cas_err = restarted
            .commit_save_as_checkpoint(&ticket_b)
            .expect_err("stale CAS ticket rejected");
        assert_eq!(cas_err.code, UiErrorCode::Conflict);

        let found = restarted
            .find_save_as_by_command_id("lib-1", "cmd-save-as-1")
            .expect("lookup")
            .expect("present");
        assert_eq!(found.0, key);
        assert!(
            restarted
                .settle_save_as_command("lib-1", &key, "cmd-save-as-1")
                .expect("settle")
        );
        assert!(
            restarted
                .load_save_as_ledger("lib-1")
                .expect("empty ledger")
                .all_pending()
                .is_empty()
        );
    }

    #[test]
    fn p0_6_p0_7_p0_8_occupied_key_single_use_tickets_and_cross_instance_flock_cas() {
        let spec = app_builtin_views().into_iter().next().unwrap().spec;
        let key = PendingSaveAsKey::new("ws-cas", Some("view-1".into()));

        // P0-6: Occupied PendingSaveAsKey rejected with Conflict even with a NEW command_id!
        let mem = Arc::new(InMemoryJournalStoragePort::new());
        let journal = DualClassCommandJournal::new(mem.clone());
        let cmd1 = PendingSaveAsCommand {
            command_id: "cmd-sa-1".into(),
            source_item_id: Some("view-1".into()),
            new_name: "Copy 1".into(),
            spec: spec.clone(),
            awaiting_reconcile: true,
            reason: None,
        };
        let cmd2 = PendingSaveAsCommand {
            command_id: "cmd-sa-2".into(),
            source_item_id: Some("view-1".into()),
            new_name: "Copy 2".into(),
            spec: spec.clone(),
            awaiting_reconcile: true,
            reason: None,
        };
        let ticket1 = journal
            .prepare_save_as_checkpoint("lib-cas", "tok-a", key.clone(), cmd1.clone())
            .expect("prepare cmd1");
        journal
            .commit_save_as_checkpoint(&ticket1)
            .expect("commit cmd1");

        // Reusing single-use token MUST fail (P0-7).
        assert_eq!(
            journal
                .commit_save_as_checkpoint(&ticket1)
                .expect_err("reused ticket rejected")
                .code,
            UiErrorCode::NotFound
        );
        // Forged ticket MUST fail (P0-7).
        let forged = SaveAsCheckpointTicket {
            token: "forged-token".into(),
            library_identity: "lib-cas".into(),
            key: key.clone(),
            command: cmd2.clone(),
        };
        assert_eq!(
            journal
                .commit_save_as_checkpoint(&forged)
                .expect_err("forged ticket rejected")
                .code,
            UiErrorCode::NotFound
        );

        // Occupied PendingSaveAsKey with a different command_id MUST fail with Conflict (P0-6)!
        let occupied = journal
            .prepare_save_as_checkpoint("lib-cas", "tok-b", key.clone(), cmd2.clone())
            .expect_err("occupied key must conflict");
        assert_eq!(occupied.code, UiErrorCode::Conflict);

        // Tampered ticket payload MUST fail (P0-7).
        let key2 = PendingSaveAsKey::new("ws-cas", Some("view-2".into()));
        let mut ticket2 = journal
            .prepare_save_as_checkpoint("lib-cas", "tok-tamper", key2.clone(), cmd2.clone())
            .expect("prepare key2");
        ticket2.command.new_name = "Tampered".into();
        assert_eq!(
            journal
                .commit_save_as_checkpoint(&ticket2)
                .expect_err("tampered ticket rejected")
                .code,
            UiErrorCode::InvalidArgument
        );

        // P0-8: WorkspaceJournalStore preserves unrelated concurrent entries instead of wiping!
        let ws_store = journal.workspace_command_store("ws-cas");
        assert!(ws_store.load_unresolved().unwrap().is_empty());
        let unrelated = OrdinaryJournalEntry {
            command_id: "cmd-unrelated-other-handle".into(),
            workspace_id: "ws-cas".into(),
            category: ActionCategory::WorkWrite,
            action_key: "work.rate".into(),
            target_entity_id: "work-other".into(),
            frozen: FrozenActionTarget {
                target_entity_id: "work-other".into(),
                binding_id: None,
                expected_version: None,
                params: serde_json::json!({ "stars": 3 }),
                previous_rating100: None,
                active_filter_may_exclude: false,
            },
            idempotent_reconcilable: true,
            created_at_ms: 10,
            status: JournalCommandStatus::Pending,
            replay_intent: None,
        };
        journal
            .record_ordinary_pending(unrelated)
            .expect("record unrelated");
        // Empty save_unresolved from ws_store MUST preserve the unrelated entry!
        ws_store.save_unresolved(&[]).expect("save empty");
        let after = journal.load_ordinary("ws-cas").expect("load ordinary");
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].command_id, "cmd-unrelated-other-handle");

        // Cross-instance JsonDirJournalStoragePort OS flock CAS!
        #[cfg(not(target_arch = "wasm32"))]
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let port_a = Arc::new(JsonDirJournalStoragePort::new(dir.path()));
            let port_b = Arc::new(JsonDirJournalStoragePort::new(dir.path()));
            let j_a = DualClassCommandJournal::new(port_a);
            let j_b = DualClassCommandJournal::new(port_b);
            let t_a = j_a
                .prepare_save_as_checkpoint("lib-disk", "t1", key.clone(), cmd1.clone())
                .expect("prepare a");
            let t_b = j_b
                .prepare_save_as_checkpoint("lib-disk", "t2", key.clone(), cmd2)
                .expect("prepare b");
            j_a.commit_save_as_checkpoint(&t_a).expect("commit a");
            let err_b = j_b
                .commit_save_as_checkpoint(&t_b)
                .expect_err("cross-instance stale CAS must fail");
            assert_eq!(err_b.code, UiErrorCode::Conflict);
            let recovered = j_b
                .find_save_as_by_command_id("lib-disk", "cmd-sa-1")
                .expect("lookup")
                .expect("persisted across instances");
            assert_eq!(recovered.0, key);
        }
    }
}
