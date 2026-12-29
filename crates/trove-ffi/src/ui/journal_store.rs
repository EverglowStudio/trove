//! App-scoped async command journal store (`AppJournalCommandStore`, `WorkspaceJournalStore`,
//! and UniFFI-exported `TroveUiCommandJournal`).
//!
//! Tracks and retains journal settlement/persistence errors so no removal, mark-unknown, or
//! close flush failure is ever silently dropped.

use super::{
    UiFfiError,
    storage::{
        SqliteJournalStoragePort, load_column_preferences_from_journal,
        save_column_preferences_to_journal,
    },
};
use std::sync::{Arc, Mutex};
use trove_ui::{
    ActionCenterSnapshot, CommandPersistenceStore, DualClassCommandJournal, OrdinaryJournalEntry,
    PendingSaveAsCommand, PendingSaveAsKey, PersistedPendingCommand, SaveAsCheckpointTicket,
    SaveAsJournalEnvelope, UiError,
};

pub use trove_ui::WorkspaceJournalStore;

/// Unified workspace command persistence adapter bridging `TroveUiApp`'s live
/// [`DualClassCommandJournal`] (SQLite / OPFS-SQLite or attached foreign [`UiStoragePort`])
/// into `TroveUiActionCenter`, `TroveUiViewEditor`, and `TroveUiCoordinatorHandle`.
pub(super) struct AppJournalCommandStore {
    journal: Arc<Mutex<DualClassCommandJournal>>,
    sqlite_port: Mutex<Option<Arc<SqliteJournalStoragePort>>>,
    pub(super) workspace_id: String,
    store: Mutex<WorkspaceJournalStore>,
    journal_errors: Mutex<Vec<String>>,
    last_journal_error: Mutex<Option<UiError>>,
}

impl AppJournalCommandStore {
    pub(super) fn new(
        journal: Arc<Mutex<DualClassCommandJournal>>,
        sqlite_port: Option<Arc<SqliteJournalStoragePort>>,
        workspace_id: String,
    ) -> Self {
        let initial_store = journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .workspace_command_store(&workspace_id);
        Self {
            journal,
            sqlite_port: Mutex::new(sqlite_port),
            workspace_id,
            store: Mutex::new(initial_store),
            journal_errors: Mutex::new(Vec::new()),
            last_journal_error: Mutex::new(None),
        }
    }

    pub(super) fn replace_journal(
        &self,
        next: DualClassCommandJournal,
        next_sqlite_port: Option<Arc<SqliteJournalStoragePort>>,
    ) {
        let next_store = next.workspace_command_store(&self.workspace_id);
        *self.journal.lock().unwrap_or_else(|e| e.into_inner()) = next;
        *self.sqlite_port.lock().unwrap_or_else(|e| e.into_inner()) = next_sqlite_port;
        *self.store.lock().unwrap_or_else(|e| e.into_inner()) = next_store;
    }

    pub(super) fn current_journal(&self) -> DualClassCommandJournal {
        self.journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn sqlite_port(&self) -> Option<Arc<SqliteJournalStoragePort>> {
        self.sqlite_port
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn record_last_journal_error(&self, error: UiError) {
        *self
            .last_journal_error
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(error);
    }

    pub(super) fn record_journal_error(&self, message: String, error: UiError) {
        self.record_last_journal_error(error);
        let mut errs = self
            .journal_errors
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !errs.contains(&message) {
            errs.push(message);
        }
    }

    pub(super) fn last_journal_error(&self) -> Option<UiError> {
        self.last_journal_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn take_journal_errors(&self) -> Vec<String> {
        std::mem::take(
            &mut *self
                .journal_errors
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        )
    }

    pub(super) async fn checkpoint_ordinary_pending(
        &self,
        entry: OrdinaryJournalEntry,
    ) -> Result<(), UiError> {
        let journal = self.current_journal();
        journal.record_ordinary_pending(entry).await
    }

    pub(super) async fn mark_ordinary_unknown(&self, command_id: &str) -> Result<bool, UiError> {
        let journal = self.current_journal();
        journal
            .mark_ordinary_unknown(&self.workspace_id, command_id)
            .await
    }

    pub(super) async fn remove_ordinary_command(&self, command_id: &str) -> Result<usize, UiError> {
        let journal = self.current_journal();
        journal
            .remove_ordinary_commands(&self.workspace_id, &[command_id.to_owned()])
            .await
    }

    pub(super) async fn close(&self) -> Result<(), UiError> {
        let port = self
            .sqlite_port
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(port) = port {
            port.close().await?;
        }
        Ok(())
    }
}

impl CommandPersistenceStore for AppJournalCommandStore {
    fn load_unresolved(
        &self,
    ) -> rust_runtime::BoxFuture<'_, Result<Vec<PersistedPendingCommand>, UiError>> {
        let store = self.store.lock().unwrap_or_else(|e| e.into_inner()).clone();
        Box::pin(async move { store.load_unresolved().await })
    }

    fn save_unresolved<'a>(
        &'a self,
        commands: &'a [PersistedPendingCommand],
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>> {
        let store = self.store.lock().unwrap_or_else(|e| e.into_inner()).clone();
        Box::pin(async move { store.save_unresolved(commands).await })
    }
}

/// UniFFI handle over Rust's unified dual-class command journal (`Save-As` CAS checkpoints,
/// ordinary `ActionCenter` commands, and list column preferences), backed by Native SQLite,
/// Web OPFS SQLite, or an explicit foreign [`UiStoragePort`](super::storage::UiStoragePort).
#[derive(uniffi::Object)]
pub struct TroveUiCommandJournal {
    inner: DualClassCommandJournal,
}

impl TroveUiCommandJournal {
    pub(super) fn from_journal(inner: DualClassCommandJournal) -> Arc<Self> {
        Arc::new(Self { inner })
    }
}

#[uniffi::export]
impl TroveUiCommandJournal {
    /// Load all persisted ordinary command entries for `workspace_id` as JSON array.
    pub async fn load_ordinary_json(&self, workspace_id: String) -> Result<String, UiFfiError> {
        let entries = self.inner.load_ordinary(&workspace_id).await?;
        serde_json::to_string(&entries).map_err(UiFfiError::serialization)
    }

    /// Record a new pending ordinary command (`OrdinaryJournalEntry` JSON).
    /// Rejects duplicate `command_id` with `UiFfiError::Conflict`.
    pub async fn record_ordinary_pending_json(&self, entry_json: String) -> Result<(), UiFfiError> {
        let entry: OrdinaryJournalEntry =
            serde_json::from_str(&entry_json).map_err(UiFfiError::invalid_json)?;
        self.inner.record_ordinary_pending(entry).await?;
        Ok(())
    }

    /// Mark all unresolved ordinary entries in `workspace_id` as `unknown_awaiting_reconcile`
    /// (e.g. on worker restart or lost transport receipt) and return the updated JSON array.
    pub async fn mark_all_ordinary_unknown_json(
        &self,
        workspace_id: String,
    ) -> Result<String, UiFfiError> {
        let entries = self.inner.mark_all_ordinary_unknown(&workspace_id).await?;
        serde_json::to_string(&entries).map_err(UiFfiError::serialization)
    }

    /// Remove settled ordinary `command_ids` from `workspace_id` and return count removed.
    pub async fn remove_ordinary_commands(
        &self,
        workspace_id: String,
        command_ids: Vec<String>,
    ) -> Result<u32, UiFfiError> {
        let removed = self
            .inner
            .remove_ordinary_commands(&workspace_id, &command_ids)
            .await?;
        Ok(u32::try_from(removed).unwrap_or(u32::MAX))
    }

    /// Reconcile the ordinary command journal against a live `ActionCenterSnapshot` JSON.
    pub async fn sync_from_action_snapshot_json(
        &self,
        workspace_id: String,
        snapshot_json: String,
    ) -> Result<String, UiFfiError> {
        let snapshot: ActionCenterSnapshot =
            serde_json::from_str(&snapshot_json).map_err(UiFfiError::invalid_json)?;
        let entries = self
            .inner
            .sync_from_action_snapshot(&workspace_id, &snapshot)
            .await?;
        serde_json::to_string(&entries).map_err(UiFfiError::serialization)
    }

    /// Load the durable Save-As ledger for `library_identity` as `SaveAsJournalEnvelope` JSON.
    pub async fn load_save_as_ledger_json(
        &self,
        library_identity: String,
    ) -> Result<String, UiFfiError> {
        let ledger = self.inner.load_save_as_ledger(&library_identity).await?;
        let envelope = SaveAsJournalEnvelope::from_ledger(library_identity, &ledger);
        serde_json::to_string(&envelope).map_err(UiFfiError::serialization)
    }

    /// Prepare a CAS-guarded Save-As checkpoint ticket before dispatching any remote write.
    pub async fn prepare_save_as_checkpoint_json(
        &self,
        library_identity: String,
        token: String,
        key_json: String,
        command_json: String,
    ) -> Result<String, UiFfiError> {
        let key: PendingSaveAsKey =
            serde_json::from_str(&key_json).map_err(UiFfiError::invalid_json)?;
        let command: PendingSaveAsCommand =
            serde_json::from_str(&command_json).map_err(UiFfiError::invalid_json)?;
        let ticket = self
            .inner
            .prepare_save_as_checkpoint(&library_identity, token, key, command)
            .await?;
        serde_json::to_string(&ticket).map_err(UiFfiError::serialization)
    }

    /// Atomically commit a previously prepared single-use `SaveAsCheckpointTicket` JSON via CAS.
    /// Rejects forged, tampered, reused, or stale tickets fail-closed.
    pub async fn commit_save_as_checkpoint_json(
        &self,
        ticket_json: String,
    ) -> Result<(), UiFfiError> {
        let ticket: SaveAsCheckpointTicket =
            serde_json::from_str(&ticket_json).map_err(UiFfiError::invalid_json)?;
        self.inner.commit_save_as_checkpoint(&ticket).await?;
        Ok(())
    }

    /// Atomically commit a previously prepared single-use Save-As checkpoint strictly by
    /// its opaque Rust-issued `token`.
    pub async fn commit_save_as_checkpoint_token(&self, token: String) -> Result<(), UiFfiError> {
        self.inner
            .commit_save_as_checkpoint_by_token(&token)
            .await?;
        Ok(())
    }

    /// Settle a Save-As command strictly by `(workspace_id, source_item_id, command_id)`.
    pub async fn settle_save_as_command(
        &self,
        library_identity: String,
        workspace_id: String,
        source_item_id: Option<String>,
        command_id: String,
    ) -> Result<bool, UiFfiError> {
        let key = PendingSaveAsKey::new(workspace_id, source_item_id);
        Ok(self
            .inner
            .settle_save_as_command(&library_identity, &key, &command_id)
            .await?)
    }

    /// Recover a persisted Save-As entry strictly by original `command_id` (returns JSON or `None`).
    pub async fn find_save_as_by_command_id_json(
        &self,
        library_identity: String,
        command_id: String,
    ) -> Result<Option<String>, UiFfiError> {
        let found = self
            .inner
            .find_save_as_by_command_id(&library_identity, &command_id)
            .await?;
        match found {
            Some((key, command)) => {
                #[derive(serde::Serialize)]
                struct FoundSaveAs {
                    key: PendingSaveAsKey,
                    command: PendingSaveAsCommand,
                }
                serde_json::to_string(&FoundSaveAs { key, command })
                    .map(Some)
                    .map_err(UiFfiError::serialization)
            }
            None => Ok(None),
        }
    }

    /// Load normalized `ListColumnPreferences` JSON stored under `scope_key` (Sink 9b).
    pub async fn load_column_preferences_json(
        &self,
        scope_key: String,
    ) -> Result<Option<String>, UiFfiError> {
        load_column_preferences_from_journal(&self.inner, &scope_key).await
    }

    /// Validate and atomically save `ListColumnPreferences` JSON under `scope_key` (Sink 9b).
    pub async fn save_column_preferences_json(
        &self,
        scope_key: String,
        prefs_json: String,
    ) -> Result<(), UiFfiError> {
        save_column_preferences_to_journal(&self.inner, &scope_key, &prefs_json).await
    }
}
