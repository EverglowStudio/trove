//! Unified storage port (Native atomic filesystem + WASM foreign callback) powering
//! Sink 9b (column preferences persistence) and Sink 10a (dual-class command journal).

use super::UiFfiError;
use rust_runtime::{SendOutsideWasm, SyncOutsideWasm};
use std::sync::Arc;
use trove_ui::{
    ActionCenterSnapshot, CommandJournalStoragePort, DualClassCommandJournal,
    InMemoryJournalStoragePort, JOURNAL_NS_COLUMN_PREFS, ListColumnPreferences,
    OrdinaryJournalEntry, PendingSaveAsCommand, PendingSaveAsKey, SaveAsCheckpointTicket,
    SaveAsJournalEnvelope, UiError, UiErrorCode,
};

/// Foreign-implemented portable storage port for WASM (OPFS / IndexedDB) and Native hosts
/// requiring custom persistence. Supports atomic `load`, `save`, and `compare_and_swap` (CAS).
#[uniffi::export(foreign)]
pub trait UiStoragePort: SendOutsideWasm + SyncOutsideWasm {
    fn load(&self, namespace: String, key: String) -> Result<Option<String>, UiFfiError>;
    fn save(
        &self,
        namespace: String,
        key: String,
        payload: Option<String>,
    ) -> Result<(), UiFfiError>;
    fn compare_and_swap(
        &self,
        namespace: String,
        key: String,
        expected: Option<String>,
        next: Option<String>,
    ) -> Result<bool, UiFfiError>;
}

fn ffi_error_to_ui_error(err: UiFfiError) -> UiError {
    let code = match &err {
        UiFfiError::InvalidInput { .. } | UiFfiError::Serialization { .. } => {
            UiErrorCode::InvalidArgument
        }
        UiFfiError::NotFound { .. } => UiErrorCode::NotFound,
        UiFfiError::PermissionDenied { .. } => UiErrorCode::PermissionDenied,
        UiFfiError::Unauthenticated { .. } => UiErrorCode::Unauthenticated,
        UiFfiError::Conflict { .. } => UiErrorCode::Conflict,
        UiFfiError::VersionChanged { .. } => UiErrorCode::VersionChanged,
        UiFfiError::FailedPrecondition { .. } => UiErrorCode::FailedPrecondition,
        UiFfiError::Unavailable { .. } => UiErrorCode::Unavailable,
        UiFfiError::Unsupported { .. } => UiErrorCode::Unsupported,
        UiFfiError::Closed => UiErrorCode::Closed,
        UiFfiError::Internal { .. } => UiErrorCode::Internal,
    };
    UiError::new(code, err.to_string())
}

pub(super) struct ForeignStoragePortAdapter {
    port: Arc<dyn UiStoragePort>,
}

impl ForeignStoragePortAdapter {
    pub(super) fn new(port: Arc<dyn UiStoragePort>) -> Self {
        Self { port }
    }
}

impl CommandJournalStoragePort for ForeignStoragePortAdapter {
    fn load<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
    ) -> rust_runtime::BoxFuture<'a, Result<Option<String>, UiError>> {
        Box::pin(async move {
            self.port
                .load(namespace.to_owned(), key.to_owned())
                .map_err(ffi_error_to_ui_error)
        })
    }

    fn save<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
        payload: Option<&'a str>,
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>> {
        Box::pin(async move {
            self.port
                .save(
                    namespace.to_owned(),
                    key.to_owned(),
                    payload.map(str::to_owned),
                )
                .map_err(ffi_error_to_ui_error)
        })
    }

    fn compare_and_swap<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
        expected: Option<&'a str>,
        next: Option<&'a str>,
    ) -> rust_runtime::BoxFuture<'a, Result<bool, UiError>> {
        Box::pin(async move {
            self.port
                .compare_and_swap(
                    namespace.to_owned(),
                    key.to_owned(),
                    expected.map(str::to_owned),
                    next.map(str::to_owned),
                )
                .map_err(ffi_error_to_ui_error)
        })
    }
}

pub(super) fn make_native_or_memory_journal(
    storage_dir: Option<&str>,
) -> Result<DualClassCommandJournal, UiFfiError> {
    if let Some(dir) = storage_dir {
        if dir.trim().is_empty() || dir.contains('\0') {
            return Err(UiFfiError::invalid_input(
                "storage_dir must be a non-empty valid path",
            ));
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            return Ok(DualClassCommandJournal::new(Arc::new(
                trove_ui::JsonDirJournalStoragePort::new(dir),
            )));
        }
        #[cfg(target_arch = "wasm32")]
        {
            let _ = dir;
            return Ok(DualClassCommandJournal::new(Arc::new(
                InMemoryJournalStoragePort::new(),
            )));
        }
    }
    Ok(DualClassCommandJournal::new(Arc::new(
        InMemoryJournalStoragePort::new(),
    )))
}

pub(super) async fn load_column_preferences_from_journal(
    journal: &DualClassCommandJournal,
    scope_key: &str,
) -> Result<Option<String>, UiFfiError> {
    if scope_key.trim().is_empty() || scope_key.contains('\0') {
        return Err(UiFfiError::invalid_input(
            "column preference scope_key must be non-empty",
        ));
    }
    let Some(raw) = journal
        .storage()
        .load(JOURNAL_NS_COLUMN_PREFS, scope_key)
        .await
        .map_err(UiFfiError::from)?
    else {
        return Ok(None);
    };
    let parsed: ListColumnPreferences =
        serde_json::from_str(&raw).map_err(UiFfiError::invalid_json)?;
    serde_json::to_string(&parsed)
        .map(Some)
        .map_err(UiFfiError::serialization)
}

pub(super) async fn save_column_preferences_to_journal(
    journal: &DualClassCommandJournal,
    scope_key: &str,
    prefs_json: &str,
) -> Result<(), UiFfiError> {
    if scope_key.trim().is_empty() || scope_key.contains('\0') {
        return Err(UiFfiError::invalid_input(
            "column preference scope_key must be non-empty",
        ));
    }
    let parsed: ListColumnPreferences =
        serde_json::from_str(prefs_json).map_err(UiFfiError::invalid_json)?;
    let normalized = serde_json::to_string(&parsed).map_err(UiFfiError::serialization)?;
    journal
        .storage()
        .save(JOURNAL_NS_COLUMN_PREFS, scope_key, Some(&normalized))
        .await
        .map_err(UiFfiError::from)
}

/// UniFFI handle over Rust's unified dual-class command journal (`Save-As` CAS checkpoints,
/// ordinary `ActionCenter` commands, and list column preferences), backed by either Native
/// atomic directory storage or a foreign [`UiStoragePort`] callback (OPFS / IndexedDB / custom).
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
        self.inner.commit_save_as_checkpoint_by_token(&token).await?;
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
