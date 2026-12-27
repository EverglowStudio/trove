//! Action execution driver with live pairing checks, execution-boundary permission ceilings,
//! durable SQLite/OPFS pre-dispatch journal checkpointing, and fail-explicit settlement.

use super::{
    UiFfiError, app_state::AppCoordinator, journal_store::AppJournalCommandStore, portable_unix_ms,
};
use trove_core::library::Library;
use trove_ui::{
    ActionCategory, ActionCenterSnapshot, ActionIntent, ActionReply, ActionWork, CommandReceipt,
    JournalCommandStatus, OrdinaryJournalEntry, ReconcileOutcome, UiError, UiErrorCode,
    canonical_category_for_action_key, driver::execute_action_work_with_store,
};

pub(super) fn is_transient_reconcile_error(error: &UiError) -> bool {
    matches!(
        error.code,
        UiErrorCode::Closed
            | UiErrorCode::Unavailable
            | UiErrorCode::DeadlineExceeded
            | UiErrorCode::ResourceExhausted
            | UiErrorCode::Cancelled
            | UiErrorCode::OutcomeUnknown
    )
}

pub(super) fn classify_reconcile_precheck_error(error: UiError) -> ReconcileOutcome {
    if is_transient_reconcile_error(&error) {
        ReconcileOutcome::Unknown {
            reason: error.message,
        }
    } else if matches!(
        error.code,
        UiErrorCode::Conflict | UiErrorCode::VersionChanged
    ) {
        ReconcileOutcome::Conflict { error }
    } else {
        ReconcileOutcome::ConfirmedFailed { error }
    }
}

/// Shared fail-closed permission guard for both `TroveUiActionCenter` and
/// `TroveUiCoordinatorHandle` action dispatch (P0-3).
pub(super) fn enforce_action_intent_permissions(
    intent: &mut ActionIntent,
    coordinator: &AppCoordinator,
) -> Result<(), UiFfiError> {
    match intent {
        ActionIntent::SetReadOnlyCeiling { read_only } => {
            *read_only = *read_only || coordinator.read_only_ceiling();
        }
        ActionIntent::RateWork { .. } | ActionIntent::DispatchUndo { .. }
            if coordinator.read_only_ceiling() =>
        {
            return Err(UiFfiError::PermissionDenied {
                message: "cannot execute mutating action while app read-only ceiling is active"
                    .into(),
            });
        }
        ActionIntent::Dispatch {
            category,
            action_key,
            ..
        } => {
            let canonical = canonical_category_for_action_key(action_key);
            let is_write = category.is_write() || canonical != Some(ActionCategory::ReadNav);
            if coordinator.read_only_ceiling() && is_write {
                return Err(UiFfiError::PermissionDenied {
                    message: format!(
                        "cannot execute mutating action `{action_key}` while app read-only ceiling is active"
                    ),
                });
            }
            if matches!(
                action_key.as_str(),
                "view.save" | "view.write" | "view.delete" | "view.rerandomize"
            ) && !coordinator.can_write_views()
            {
                return Err(UiFfiError::PermissionDenied {
                    message: format!("app does not allow view write action `{action_key}`"),
                });
            }
            if matches!(
                category,
                ActionCategory::ConfigManage | ActionCategory::TaskControl
            ) {
                let caps = coordinator.capabilities();
                if !caps.local_management && !caps.remote_management {
                    return Err(UiFfiError::PermissionDenied {
                        message: format!(
                            "management authorization is required for action `{action_key}`"
                        ),
                    });
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn attach_journal_settle_error_to_receipt(receipt: &mut CommandReceipt, error: &UiError) {
    let settle_diag = serde_json::json!({
        "code": error.code,
        "message": error.message,
    });
    match &mut receipt.detail {
        Some(serde_json::Value::Object(map)) => {
            map.insert("journal_settle_error".into(), settle_diag);
        }
        Some(existing) => {
            let prev = std::mem::replace(existing, serde_json::Value::Null);
            *existing = serde_json::json!({
                "detail": prev,
                "journal_settle_error": settle_diag,
            });
        }
        None => {
            receipt.detail = Some(serde_json::json!({
                "journal_settle_error": settle_diag,
            }));
        }
    }
}

/// Execute one `ActionWork` with live pairing verification, execution-time write ceiling
/// enforcement (protecting bridged actions too, P0-3), durable pre-dispatch SQLite/OPFS
/// journal checkpointing BEFORE any mutation executes on `Library` (P0-9), and explicit
/// error surfacing if journal settlement or unknown-marking fails (P1-06).
pub(super) async fn execute_action_work_with_journal_checkpoint(
    lib: &Library,
    store: &AppJournalCommandStore,
    coord: &AppCoordinator,
    work: ActionWork,
    action_snapshot: impl FnOnce() -> Option<ActionCenterSnapshot>,
) -> ActionReply {
    if matches!(work, ActionWork::PersistUnresolved { .. }) {
        let reply = execute_action_work_with_store(lib, store, work).await;
        if let ActionReply::PersistFailed { ref error } = reply {
            store.record_journal_error(
                format!("failed to persist unresolved action commands: {error}"),
                error.clone(),
            );
        }
        return reply;
    }

    let rating_work_id = match &work {
        ActionWork::ExecuteWorkRating { work_id, .. } => Some(work_id.clone()),
        ActionWork::ReconcileCommand {
            action_key,
            target_entity_id,
            ..
        } if matches!(
            action_key.as_str(),
            "work.rate"
                | "work.clearRating"
                | "work.clear_rating"
                | "work.undoRating"
                | "work.undo_rating"
        ) =>
        {
            Some(target_entity_id.clone())
        }
        _ => None,
    };

    if let Err(error) = coord.verify_library_pairing_ui().await {
        return match work {
            ActionWork::ExecuteCommand { command_id, .. }
            | ActionWork::ExecuteWorkRating { command_id, .. } => {
                ActionReply::Failed { command_id, error }
            }
            ActionWork::ReconcileCommand { command_id, .. } => ActionReply::Reconciled {
                command_id,
                outcome: classify_reconcile_precheck_error(error),
            },
            ActionWork::PersistUnresolved { .. } => unreachable!(),
        };
    }

    // Execution-time ceiling enforcement (P0-3: protects R2 Inspector -> ActionCenter bridge too).
    match &work {
        ActionWork::ExecuteWorkRating { command_id, .. } if coord.read_only_ceiling() => {
            return ActionReply::Failed {
                command_id: command_id.clone(),
                error: UiError::permission_denied(
                    "work rating rejected at execution boundary: read-only ceiling is active",
                ),
            };
        }
        ActionWork::ExecuteCommand {
            command_id,
            category,
            action_key,
            ..
        } => {
            let canonical = canonical_category_for_action_key(action_key);
            let is_write = category.is_write() || canonical != Some(ActionCategory::ReadNav);
            if coord.read_only_ceiling() && is_write {
                return ActionReply::Failed {
                    command_id: command_id.clone(),
                    error: UiError::permission_denied(format!(
                        "action `{action_key}` rejected at execution boundary: read-only ceiling is active"
                    )),
                };
            }
            if matches!(
                action_key.as_str(),
                "view.save" | "view.write" | "view.delete" | "view.rerandomize"
            ) && !coord.can_write_views()
            {
                return ActionReply::Failed {
                    command_id: command_id.clone(),
                    error: UiError::permission_denied(format!(
                        "action `{action_key}` rejected at execution boundary: view writes disabled"
                    )),
                };
            }
            if matches!(
                category,
                ActionCategory::ConfigManage | ActionCategory::TaskControl
            ) {
                let caps = coord.capabilities();
                if !caps.local_management && !caps.remote_management {
                    return ActionReply::Failed {
                        command_id: command_id.clone(),
                        error: UiError::permission_denied(format!(
                            "action `{action_key}` rejected at execution boundary: management authorization required"
                        )),
                    };
                }
            }
        }
        _ => {}
    }

    // P0-9: Durable pre-dispatch checkpointing BEFORE executing any mutation on `Library`.
    let checkpointed_command_id: Option<String> = match &work {
        ActionWork::ExecuteWorkRating { command_id, .. } => {
            let checkpoint = match action_snapshot() {
                Some(snapshot) => {
                    let journal = store.current_journal();
                    journal
                        .checkpoint_rating(&store.workspace_id, &snapshot, &work)
                        .await
                }
                None => Err(UiError::new(
                    UiErrorCode::Closed,
                    "action center unavailable",
                )),
            };
            if let Err(error) = checkpoint {
                store.record_last_journal_error(error.clone());
                return ActionReply::Failed {
                    command_id: command_id.clone(),
                    error,
                };
            }
            Some(command_id.clone())
        }
        ActionWork::ExecuteCommand {
            command_id,
            category,
            action_key,
            frozen,
        } if category.is_write() => {
            let entry = OrdinaryJournalEntry {
                command_id: command_id.clone(),
                workspace_id: store.workspace_id.clone(),
                category: *category,
                action_key: action_key.clone(),
                target_entity_id: frozen.target_entity_id.clone(),
                frozen: frozen.clone(),
                idempotent_reconcilable: true,
                created_at_ms: portable_unix_ms().unwrap_or(0),
                status: JournalCommandStatus::Pending,
            };
            if let Err(error) = store.checkpoint_ordinary_pending(entry).await {
                store.record_last_journal_error(error.clone());
                return ActionReply::Failed {
                    command_id: command_id.clone(),
                    error,
                };
            }
            Some(command_id.clone())
        }
        _ => None,
    };

    let mut reply = match execute_action_work_with_store(lib, store, work).await {
        ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::ConfirmedFailed { error },
        } if is_transient_reconcile_error(&error) => ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::Unknown {
                reason: error.message,
            },
        },
        other => other,
    };

    // Explicitly settle or transition journal state and surface ANY persistence error (P1-06).
    match &mut reply {
        ActionReply::Succeeded {
            command_id,
            receipt,
        } => {
            if let Err(err) = store.remove_ordinary_command(command_id).await {
                store.record_journal_error(
                    format!("failed to remove settled ordinary command `{command_id}`: {err}"),
                    err.clone(),
                );
                attach_journal_settle_error_to_receipt(receipt, &err);
            }
            coord.on_action_receipt(receipt, rating_work_id).await;
        }
        ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::ConfirmedSucceeded { receipt },
        } => {
            if let Err(err) = store.remove_ordinary_command(command_id).await {
                store.record_journal_error(
                    format!("failed to remove reconciled ordinary command `{command_id}`: {err}"),
                    err.clone(),
                );
                attach_journal_settle_error_to_receipt(receipt, &err);
            }
            coord.on_action_receipt(receipt, rating_work_id).await;
        }
        ActionReply::Failed { command_id, error } if error.code == UiErrorCode::OutcomeUnknown => {
            // OutcomeUnknown transitions ActionCenter to UnknownAwaitingReconcile; NEVER remove!
            if let Err(err) = store.mark_ordinary_unknown(command_id).await {
                store.record_journal_error(
                    format!(
                        "failed to mark uncertain ordinary command `{command_id}` unknown: {err}"
                    ),
                    err.clone(),
                );
                error.message = format!("{}; journal persistence failed: {err}", error.message);
            }
        }
        ActionReply::OutcomeUnknown { command_id, reason } => {
            if let Err(err) = store.mark_ordinary_unknown(command_id).await {
                store.record_journal_error(
                    format!(
                        "failed to mark uncertain ordinary command `{command_id}` unknown: {err}"
                    ),
                    err.clone(),
                );
                *reason = format!("{reason}; journal persistence failed: {err}");
            }
        }
        ActionReply::Failed { command_id, error }
            if checkpointed_command_id.as_deref() == Some(command_id.as_str()) =>
        {
            if let Err(err) = store.remove_ordinary_command(command_id).await {
                store.record_journal_error(
                    format!("failed to remove failed ordinary command `{command_id}`: {err}"),
                    err.clone(),
                );
                error.message = format!("{}; journal cleanup failed: {err}", error.message);
            }
        }
        ActionReply::Reconciled {
            command_id,
            outcome:
                ReconcileOutcome::ConfirmedFailed { error } | ReconcileOutcome::Conflict { error },
        } => {
            if let Err(err) = store.remove_ordinary_command(command_id).await {
                store.record_journal_error(
                    format!("failed to remove reconciled failed command `{command_id}`: {err}"),
                    err.clone(),
                );
                error.message = format!("{}; journal cleanup failed: {err}", error.message);
            }
        }
        ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::ConfirmedNotApplied | ReconcileOutcome::NotFoundOnServer,
        } => {
            if let Err(err) = store.remove_ordinary_command(command_id).await {
                store.record_journal_error(
                    format!(
                        "failed to remove reconciled unapplied command `{command_id}`: {err}"
                    ),
                    err,
                );
            }
        }
        ActionReply::Reconciled {
            command_id,
            outcome: ReconcileOutcome::StillPending | ReconcileOutcome::Unknown { .. },
        } => {
            if let Err(err) = store.mark_ordinary_unknown(command_id).await {
                store.record_journal_error(
                    format!(
                        "failed to retain unknown status for command `{command_id}`: {err}"
                    ),
                    err,
                );
            }
        }
        _ => {}
    }

    reply
}
