//! Live `TroveUiViewEditor` wired directly to `DualClassCommandJournal` (SQLite / OPFS-SQLite)
//! for atomic Save-As CAS checkpointing, uncertain-outcome recovery, and explicit journal
//! error surfacing (zero production dependency on `SaveAsLedgerStore` or `ui/save_as.rs`).

use super::{
    ClosableSession, Delivery, UiCloseReport, UiFactEvent, UiFfiError, UiSession,
    UiSnapshotEnvelope, app_state::AppCoordinator, journal_store::AppJournalCommandStore, rows,
};
use rust_runtime::{BoxFuture, BoxStream};
use rust_state::{Input, Store};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use trove_core::library::Library;
use trove_ui::{
    PendingSaveAsCommand, PendingSaveAsKey, SaveAsReconcileOutcome, UiError, UiErrorCode,
    ViewEditorIntent, ViewEditorPhase, ViewEditorReply, ViewEditorSession, ViewEditorSnapshot,
    ViewEditorWork,
    driver::{execute_view_editor_work, prepare_editor_intent, read_consistent_view_record},
    is_uncertain_save_as_error,
};

#[derive(uniffi::Object)]
pub struct TroveUiViewEditor {
    pub(super) session: UiSession<ViewEditorSession>,
    coordinator: Arc<AppCoordinator>,
    command_store: Arc<AppJournalCommandStore>,
    requested_can_publish_mounts: bool,
    ledger_key: PendingSaveAsKey,
    cached_pending_save_as: Arc<Mutex<Option<PendingSaveAsCommand>>>,
    journal_errors: Arc<Mutex<Vec<String>>>,
}

impl TroveUiViewEditor {
    pub(super) async fn sync_live_permissions(&self) {
        let read_only = self.coordinator.read_only_ceiling();
        let permissions = self
            .coordinator
            .editor_permissions(self.requested_can_publish_mounts);
        let _ = self
            .session
            .dispatch(ViewEditorIntent::SetReadOnlyCeiling { read_only })
            .await;
        let _ = self
            .session
            .dispatch(ViewEditorIntent::SetPermissions { permissions })
            .await;
    }

    pub(super) async fn open(
        core_library: &Arc<Library>,
        coordinator: &Arc<AppCoordinator>,
        command_store: &Arc<AppJournalCommandStore>,
        existing_view_id: Option<String>,
        can_publish_mounts: bool,
    ) -> Result<Arc<Self>, UiFfiError> {
        coordinator.verify_library_pairing_ffi().await?;
        let permissions = coordinator.editor_permissions(can_publish_mounts);
        let workspace_id = core_library.space().workspace_id.clone();
        let (mut initial, initial_orig_published, ledger_key) = match existing_view_id {
            Some(view_ref) => {
                if view_ref.trim().is_empty() {
                    return Err(UiFfiError::invalid_input(
                        "existing_view_id must be non-empty when provided",
                    ));
                }
                let resolved = coordinator.resolve_view_for_host(&view_ref).await?;
                match resolved.persisted_item_id {
                    Some(item_id) => {
                        let (record, version) =
                            read_consistent_view_record(core_library, &item_id).await?;
                        let orig_pub = record.spec.mount.as_ref().is_some_and(|m| m.publish);
                        let key = PendingSaveAsKey::new(workspace_id, Some(item_id));
                        (
                            ViewEditorSession::from_record(&record, Some(version), permissions),
                            orig_pub,
                            key,
                        )
                    }
                    None => {
                        let key = PendingSaveAsKey::new(
                            workspace_id,
                            Some(format!("builtin:{}", resolved.view_id)),
                        );
                        (
                            ViewEditorSession::for_new_spec(resolved.spec, permissions),
                            false,
                            key,
                        )
                    }
                }
            }
            None => {
                let mut template = coordinator
                    .resolve_view_for_host("recent_imports")
                    .await?
                    .spec;
                template.name = "Untitled View".into();
                template.mount = None;
                let key = PendingSaveAsKey::new(workspace_id, None);
                (
                    ViewEditorSession::for_new_spec(template, permissions),
                    false,
                    key,
                )
            }
        };

        // Rehydrate any unresolved/uncertain Save-As command directly from DualClassCommandJournal
        // (SQLite / OPFS-SQLite), failing closed if durable storage is corrupt/unreadable.
        let journal = command_store.current_journal();
        let retained = journal
            .get_save_as_for_key(&coordinator.library_identity, &ledger_key)
            .await
            .map_err(UiFfiError::from)?
            .map(|mut cmd| {
                cmd.awaiting_reconcile = true;
                cmd
            });
        if let Some(ref pending) = retained {
            initial = initial.with_pending_save_as(Some(pending.clone()));
        }

        let mut store = Store::new(initial);
        if coordinator.read_only_ceiling() {
            let _ = store.dispatch(Input::Send(ViewEditorIntent::SetReadOnlyCeiling {
                read_only: true,
            }));
        }

        let driver_lib = core_library.clone();
        let driver_coord = coordinator.clone();
        let driver_store = command_store.clone();
        let original_published_mount = Arc::new(AtomicBool::new(initial_orig_published));
        let drv_orig_published = original_published_mount.clone();
        let drv_ledger_key = ledger_key.clone();
        let cached_pending_save_as = Arc::new(Mutex::new(retained));
        let drv_cached = cached_pending_save_as.clone();
        let journal_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let drv_journal_errors = journal_errors.clone();

        let session = UiSession::start_from_store(
            store,
            |_: &ViewEditorSnapshot| 0,
            |view, _| serde_json::to_string(view),
            rows::Layout::Plain,
            Delivery::Internal,
            move |_id, work, _cancel| {
                let lib = driver_lib.clone();
                let coord = driver_coord.clone();
                let cmd_store = driver_store.clone();
                let orig_published = drv_orig_published.clone();
                let key = drv_ledger_key.clone();
                let cached = drv_cached.clone();
                let j_errors = drv_journal_errors.clone();
                let save_cmd_id = match &work {
                    ViewEditorWork::SaveView { command_id, .. }
                    | ViewEditorWork::SaveAsView { command_id, .. }
                    | ViewEditorWork::ReconcileSaveAsReceipt { command_id, .. } => {
                        Some(command_id.clone())
                    }
                    ViewEditorWork::RunIsolatedPreview { .. } => None,
                };
                async move {
                    let record_err = |msg: String, err: UiError| {
                        cmd_store.record_journal_error(msg.clone(), err);
                        let mut list = j_errors.lock().unwrap_or_else(|e| e.into_inner());
                        if !list.contains(&msg) {
                            list.push(msg);
                        }
                    };

                    if let Err(error) = coord.verify_library_pairing_ui().await {
                        return Ok(match work {
                            ViewEditorWork::RunIsolatedPreview { .. } => {
                                ViewEditorReply::PreviewFailed { error }
                            }
                            ViewEditorWork::SaveView { .. } => {
                                ViewEditorReply::SaveFailed { error }
                            }
                            ViewEditorWork::SaveAsView { command_id, .. } => {
                                let journal = cmd_store.current_journal();
                                let mut normalized = normalize_save_as_error(error);
                                if is_uncertain_save_as_error(&normalized) {
                                    if let Err(err) = journal
                                        .mark_save_as_unknown(
                                            &coord.library_identity,
                                            &key,
                                            &command_id,
                                            normalized.message.clone(),
                                        )
                                        .await
                                    {
                                        record_err(
                                            format!(
                                                "failed to persist uncertain save-as `{command_id}`: {err}"
                                            ),
                                            err.clone(),
                                        );
                                        normalized.message = format!(
                                            "{}; journal update failed: {err}",
                                            normalized.message
                                        );
                                    }
                                } else {
                                    match journal
                                        .settle_save_as_command(
                                            &coord.library_identity,
                                            &key,
                                            &command_id,
                                        )
                                        .await
                                    {
                                        Ok(_) => {
                                            clear_cached_matching(&cached, &command_id);
                                        }
                                        Err(err) => {
                                            record_err(
                                                format!(
                                                    "failed to settle rejected save-as `{command_id}`: {err}"
                                                ),
                                                err.clone(),
                                            );
                                            normalized.message = format!(
                                                "{}; journal settle failed: {err}",
                                                normalized.message
                                            );
                                        }
                                    }
                                }
                                ViewEditorReply::SaveFailed { error: normalized }
                            }
                            ViewEditorWork::ReconcileSaveAsReceipt { command_id, .. } => {
                                // Receipt check failed before verifying server state: preserve pending entry!
                                let journal = cmd_store.current_journal();
                                let reason = error.message;
                                if let Err(err) = journal
                                    .mark_save_as_unknown(
                                        &coord.library_identity,
                                        &key,
                                        &command_id,
                                        reason.clone(),
                                    )
                                    .await
                                {
                                    record_err(
                                        format!(
                                            "failed to retain uncertain save-as `{command_id}`: {err}"
                                        ),
                                        err,
                                    );
                                }
                                ViewEditorReply::SaveAsReceiptReconciled {
                                    command_id,
                                    outcome: SaveAsReconcileOutcome::Unknown { reason },
                                }
                            }
                        });
                    }

                    // Execution-boundary permission checks before touching durable journal or Library.
                    match &work {
                        ViewEditorWork::SaveView { spec, .. } => {
                            let live_perms = coord.editor_permissions(can_publish_mounts);
                            if let Err(error) = live_perms
                                .check_save_allowed(spec, orig_published.load(Ordering::Acquire))
                            {
                                return Ok(ViewEditorReply::SaveFailed { error });
                            }
                        }
                        ViewEditorWork::SaveAsView {
                            command_id,
                            source_item_id,
                            new_name,
                            spec,
                        } => {
                            let live_perms = coord.editor_permissions(can_publish_mounts);
                            if let Err(mut error) = live_perms.check_save_allowed(spec, false) {
                                let journal = cmd_store.current_journal();
                                match journal
                                    .settle_save_as_command(
                                        &coord.library_identity,
                                        &key,
                                        command_id,
                                    )
                                    .await
                                {
                                    Ok(_) => clear_cached_matching(&cached, command_id),
                                    Err(err) => {
                                        record_err(
                                            format!(
                                                "failed to settle unauthorized save-as `{command_id}`: {err}"
                                            ),
                                            err.clone(),
                                        );
                                        error.message = format!(
                                            "{}; journal settle failed: {err}",
                                            error.message
                                        );
                                    }
                                }
                                return Ok(ViewEditorReply::SaveFailed { error });
                            }

                            // Atomic pre-dispatch Save-As CAS checkpoint directly in DualClassCommandJournal
                            // (SQLite / OPFS-SQLite). Fails closed without sending any write on conflict or I/O failure.
                            let pending_cmd = PendingSaveAsCommand {
                                command_id: command_id.clone(),
                                source_item_id: source_item_id.clone(),
                                new_name: new_name.clone(),
                                spec: (**spec).clone(),
                                awaiting_reconcile: true,
                                reason: Some("in_flight_save_as".into()),
                            };
                            let journal = cmd_store.current_journal();
                            if let Err(error) = journal
                                .checkpoint_save_as_for_execution(
                                    &coord.library_identity,
                                    key.clone(),
                                    pending_cmd.clone(),
                                )
                                .await
                            {
                                record_err(
                                    format!(
                                        "failed to CAS-checkpoint save-as `{command_id}` before dispatch: {error}"
                                    ),
                                    error.clone(),
                                );
                                return Ok(ViewEditorReply::SaveFailed { error });
                            }
                            *cached.lock().unwrap_or_else(|e| e.into_inner()) = Some(pending_cmd);
                        }
                        ViewEditorWork::RunIsolatedPreview { .. }
                        | ViewEditorWork::ReconcileSaveAsReceipt { .. } => {}
                    }

                    let is_save_as = matches!(work, ViewEditorWork::SaveAsView { .. });
                    let is_reconcile_receipt =
                        matches!(work, ViewEditorWork::ReconcileSaveAsReceipt { .. });
                    let reply = execute_view_editor_work(&lib, work).await;

                    if is_reconcile_receipt
                        && let ViewEditorReply::SaveAsReceiptReconciled {
                            ref command_id,
                            ref outcome,
                        } = reply
                    {
                        let journal = cmd_store.current_journal();
                        match outcome {
                            SaveAsReconcileOutcome::ConfirmedApplied {
                                record,
                                new_version,
                            } => {
                                match journal
                                    .settle_save_as_command(
                                        &coord.library_identity,
                                        &key,
                                        command_id,
                                    )
                                    .await
                                {
                                    Ok(_) => clear_cached_matching(&cached, command_id),
                                    Err(err) => {
                                        record_err(
                                            format!(
                                                "failed to settle reconciled save-as `{command_id}` in journal: {err}"
                                            ),
                                            err,
                                        );
                                    }
                                }
                                let commit_id = if !command_id.trim().is_empty() {
                                    command_id.clone()
                                } else {
                                    format!("view:save:{}", record.item_id)
                                };
                                coord.on_view_save(commit_id, new_version.clone()).await;
                            }
                            SaveAsReconcileOutcome::ConfirmedNotApplied => {
                                let reason = "confirmed_not_applied_awaiting_retry".to_owned();
                                if let Err(err) = journal
                                    .mark_save_as_unknown(
                                        &coord.library_identity,
                                        &key,
                                        command_id,
                                        reason.clone(),
                                    )
                                    .await
                                {
                                    record_err(
                                        format!(
                                            "failed to preserve unapplied save-as `{command_id}` in journal: {err}"
                                        ),
                                        err,
                                    );
                                } else {
                                    let mut slot =
                                        cached.lock().unwrap_or_else(|e| e.into_inner());
                                    if let Some(p) = slot.as_mut()
                                        && p.command_id == *command_id
                                    {
                                        p.awaiting_reconcile = true;
                                        p.reason = Some(reason);
                                    }
                                }
                            }
                            SaveAsReconcileOutcome::Unknown { reason } => {
                                if let Err(err) = journal
                                    .mark_save_as_unknown(
                                        &coord.library_identity,
                                        &key,
                                        command_id,
                                        reason.clone(),
                                    )
                                    .await
                                {
                                    record_err(
                                        format!(
                                            "failed to retain unknown save-as `{command_id}` in journal: {err}"
                                        ),
                                        err,
                                    );
                                }
                            }
                            SaveAsReconcileOutcome::Conflict { .. } => {
                                match journal
                                    .settle_save_as_command(
                                        &coord.library_identity,
                                        &key,
                                        command_id,
                                    )
                                    .await
                                {
                                    Ok(_) => clear_cached_matching(&cached, command_id),
                                    Err(err) => {
                                        record_err(
                                            format!(
                                                "failed to settle conflicting save-as `{command_id}` in journal: {err}"
                                            ),
                                            err,
                                        );
                                    }
                                }
                            }
                        }
                        return Ok(reply);
                    }

                    if is_save_as && let Some(ref cmd_id) = save_cmd_id {
                        let journal = cmd_store.current_journal();
                        match reply {
                            ViewEditorReply::SavedAs {
                                record,
                                new_version,
                            } => {
                                match journal
                                    .settle_save_as_command(&coord.library_identity, &key, cmd_id)
                                    .await
                                {
                                    Ok(_) => clear_cached_matching(&cached, cmd_id),
                                    Err(err) => {
                                        record_err(
                                            format!(
                                                "failed to settle completed save-as `{cmd_id}` in journal: {err}"
                                            ),
                                            err,
                                        );
                                    }
                                }
                                let commit_id = if !cmd_id.trim().is_empty() {
                                    cmd_id.clone()
                                } else {
                                    format!("view:save:{}", record.item_id)
                                };
                                coord.on_view_save(commit_id, new_version.clone()).await;
                                return Ok(ViewEditorReply::SavedAs {
                                    record,
                                    new_version,
                                });
                            }
                            ViewEditorReply::SaveFailed { error } => {
                                let mut normalized = normalize_save_as_error(error);
                                if is_uncertain_save_as_error(&normalized) {
                                    match journal
                                        .mark_save_as_unknown(
                                            &coord.library_identity,
                                            &key,
                                            cmd_id,
                                            normalized.message.clone(),
                                        )
                                        .await
                                    {
                                        Ok(_) => {
                                            let mut slot =
                                                cached.lock().unwrap_or_else(|e| e.into_inner());
                                            if let Some(p) = slot.as_mut()
                                                && p.command_id == *cmd_id
                                            {
                                                p.awaiting_reconcile = true;
                                                p.reason = Some(normalized.message.clone());
                                            }
                                        }
                                        Err(err) => {
                                            record_err(
                                                format!(
                                                    "failed to mark save-as `{cmd_id}` unknown in journal: {err}"
                                                ),
                                                err.clone(),
                                            );
                                            normalized.message = format!(
                                                "{}; journal update failed: {err}",
                                                normalized.message
                                            );
                                        }
                                    }
                                } else {
                                    match journal
                                        .settle_save_as_command(
                                            &coord.library_identity,
                                            &key,
                                            cmd_id,
                                        )
                                        .await
                                    {
                                        Ok(_) => clear_cached_matching(&cached, cmd_id),
                                        Err(err) => {
                                            record_err(
                                                format!(
                                                    "failed to settle failed save-as `{cmd_id}` in journal: {err}"
                                                ),
                                                err.clone(),
                                            );
                                            normalized.message = format!(
                                                "{}; journal settle failed: {err}",
                                                normalized.message
                                            );
                                        }
                                    }
                                }
                                return Ok(ViewEditorReply::SaveFailed { error: normalized });
                            }
                            other => return Ok(other),
                        }
                    }

                    if let ViewEditorReply::Saved {
                        ref record,
                        ref new_version,
                    } = reply
                    {
                        orig_published.store(
                            record.spec.mount.as_ref().is_some_and(|m| m.publish),
                            Ordering::Release,
                        );
                        let commit_id = save_cmd_id
                            .filter(|id| !id.trim().is_empty())
                            .unwrap_or_else(|| format!("view:save:{}", record.item_id));
                        coord.on_view_save(commit_id, new_version.clone()).await;
                    }
                    Ok(reply)
                }
            },
        )?;

        Ok(Arc::new(Self {
            session,
            coordinator: coordinator.clone(),
            command_store: command_store.clone(),
            requested_can_publish_mounts: can_publish_mounts,
            ledger_key,
            cached_pending_save_as,
            journal_errors,
        }))
    }
}

fn normalize_save_as_error(mut error: UiError) -> UiError {
    if matches!(
        error.code,
        UiErrorCode::Closed | UiErrorCode::ResourceExhausted
    ) {
        error.code = UiErrorCode::Unavailable;
        error.retryable = true;
    }
    error
}

fn clear_cached_matching(slot: &Arc<Mutex<Option<PendingSaveAsCommand>>>, command_id: &str) {
    let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
    if guard
        .as_ref()
        .is_some_and(|cmd| cmd.command_id == command_id)
    {
        *guard = None;
    }
}

#[uniffi::export]
impl TroveUiViewEditor {
    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.session.states()
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts()
    }

    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.session.facts_after(cursor)
    }

    pub async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let mut intent: ViewEditorIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        intent = prepare_editor_intent(
            intent,
            self.session.current_view()?.pending_save_as.as_ref(),
        );
        match &mut intent {
            ViewEditorIntent::SetPermissions { permissions } => {
                let ceiling = self
                    .coordinator
                    .editor_permissions(self.requested_can_publish_mounts);
                permissions.can_write_views =
                    permissions.can_write_views && ceiling.can_write_views;
                permissions.can_publish_mounts =
                    permissions.can_publish_mounts && ceiling.can_publish_mounts;
                permissions.allow_management_actions =
                    permissions.allow_management_actions && ceiling.allow_management_actions;
                permissions
                    .granted_action_permissions
                    .retain(|perm| ceiling.granted_action_permissions.contains(perm));
                permissions
                    .denied_field_keys
                    .extend(ceiling.denied_field_keys.iter().cloned());
            }
            ViewEditorIntent::SetReadOnlyCeiling { read_only } => {
                *read_only = *read_only || self.coordinator.read_only_ceiling();
            }
            _ => {}
        }
        self.session.dispatch(intent).await
    }

    /// Perform a strictly read-only receipt check for any unresolved Save-As command retained
    /// across timeout, cancel, or editor reopen using the exact original `command_id`.
    /// NEVER auto-creates a view; if not applied or uncertain, preserves the pending entry until
    /// an explicit user-triggered [`Self::retry_pending_save_as`].
    pub async fn reconcile_pending_save_as(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session
            .dispatch(ViewEditorIntent::ReconcilePendingSaveAs)
            .await
    }

    /// Explicitly retry an unresolved pending Save-As command under live Rust write
    /// authorization, reusing its preserved `command_id`.
    pub async fn retry_pending_save_as(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.session
            .dispatch(ViewEditorIntent::RetryPendingSaveAs)
            .await
    }

    /// Return any unresolved Save-As command tracked by this editor or its durable SQLite journal as JSON.
    pub fn pending_save_as_json(&self) -> Result<Option<String>, UiFfiError> {
        let pending = self
            .session
            .current_view()
            .ok()
            .and_then(|v| v.pending_save_as)
            .or_else(|| {
                self.cached_pending_save_as
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            });
        match pending {
            Some(cmd) => serde_json::to_string(&cmd)
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
    }

    pub async fn close(&self) -> UiCloseReport {
        let session = self.session.clone();
        let command_store = self.command_store.clone();
        let library_identity = self.coordinator.library_identity.clone();
        let ledger_key = self.ledger_key.clone();
        let journal_errors = self.journal_errors.clone();
        self.session
            .close_once(async move {
                let mut errors = Vec::new();
                let _ = session.cleanup(ViewEditorIntent::Cancel).await;
                if let Ok(view) = session.current_view()
                    && let Some(pending) = view.pending_save_as
                {
                    let reason = pending
                        .reason
                        .unwrap_or_else(|| "editor_closed_while_save_as_pending".into());
                    let journal = command_store.current_journal();
                    if let Err(err) = journal
                        .mark_save_as_unknown(
                            &library_identity,
                            &ledger_key,
                            &pending.command_id,
                            reason,
                        )
                        .await
                    {
                        errors.push(format!(
                            "failed to persist pending save-as `{}` on close: {err}",
                            pending.command_id
                        ));
                    }
                }
                let drained = std::mem::take(
                    &mut *journal_errors.lock().unwrap_or_else(|e| e.into_inner()),
                );
                errors.extend(drained);
                let shutdown = session.shutdown().await;
                errors.extend(shutdown.errors);
                UiCloseReport {
                    clean: errors.is_empty(),
                    errors,
                }
            })
            .await
    }
}

impl ClosableSession for TroveUiViewEditor {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiViewEditor {
    fn drop(&mut self) {
        if let Ok(view) = self.session.current_view()
            && let Some(pending) = view.pending_save_as
            && (pending.awaiting_reconcile || matches!(view.phase, ViewEditorPhase::Saving))
        {
            *self
                .cached_pending_save_as
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(pending);
        }
        self.session.cancel();
    }
}
