//! §3.4 T-2h Auto-Import & Auto-Cancel runtime orchestration.
use super::*;
use crate::{
    AutoCancelState, InventoryAutoCancelReservation,
    account_inventory::{
        AutoCancelTickReport,
        auto_cancel::{
            AUTO_CANCEL_TIMEOUT_MARGIN_MS, AutoCancelFenceOutcome, PullEvaluation,
            membership_revocation_reason, terms_match_reservation,
        },
    },
    store::records::{PendingInventoryEffect, PendingInventoryEffectPayload},
};
use wire::{InventoryAction, InventoryResult};

impl Management {
    pub(crate) async fn poll_auto_cancel_tick(&self) -> Result<AutoCancelTickReport> {
        let _work = self.admit_work()?;
        // A WAL snapshot may skip an idle tick, but must never drive an effect or
        // a cancellation. Re-read any work on the primary as in an explicit tick.
        if !std::ptr::eq(self.platform.read_connection(), self.platform.connection())
            && self.store.auto_cancel_poll_is_idle().await?
        {
            return Ok(AutoCancelTickReport::default());
        }
        self.run_admitted_auto_cancel_tick(None).await
    }

    /// Execute one deterministic pass over pending inventory effects and due auto-cancel reservations.
    pub async fn run_auto_cancel_tick(
        &self,
        account_id: Option<Uuid>,
    ) -> Result<AutoCancelTickReport> {
        let _work = self.admit_work()?;
        self.run_admitted_auto_cancel_tick(account_id).await
    }

    async fn run_admitted_auto_cancel_tick(
        &self,
        account_id: Option<Uuid>,
    ) -> Result<AutoCancelTickReport> {
        let worker = Worker {
            owner: self.self_weak(),
            platform: self.platform.clone(),
            download_admission: self.download_admission.clone(),
            scratch_admission: self.scratch_admission.clone(),
            store: self.store.clone(),
            ingest: self.ingest.clone(),
            plugins: self.plugins.clone(),
            registry: self.registry.clone(),
            routes: self.routes_runtime().cloned(),
            projection_locks: self.projection_locks.clone(),
            shutdown: self.current_active_token(),
            cancel: self.stop.child_token(),
        };
        worker.run_due_auto_cancels(account_id).await
    }

    /// Deterministically drain durable pending inventory effects (Mirror cascade pauses and
    /// auto-cancel reservation candidates) persisted atomically by `apply_inventory`.
    pub async fn drain_pending_inventory_effects(&self, account_id: Option<Uuid>) -> Result<()> {
        let _work = self.admit_work()?;
        let worker = Worker {
            owner: self.self_weak(),
            platform: self.platform.clone(),
            download_admission: self.download_admission.clone(),
            scratch_admission: self.scratch_admission.clone(),
            store: self.store.clone(),
            ingest: self.ingest.clone(),
            plugins: self.plugins.clone(),
            registry: self.registry.clone(),
            routes: self.routes_runtime().cloned(),
            projection_locks: self.projection_locks.clone(),
            shutdown: self.current_active_token(),
            cancel: self.stop.child_token(),
        };
        worker.drain_pending_inventory_effects(account_id).await
    }
}

impl Worker {
    /// Drive durable `PendingInventoryEffect` records persisted atomically during `apply_inventory`.
    /// Each effect is isolated so a transient failure on one effect never blocks others, and an
    /// effect is deleted ONLY once durably applied or definitively superseded.
    pub(super) async fn drain_pending_inventory_effects(
        &self,
        account_id: Option<Uuid>,
    ) -> Result<()> {
        let effects = self
            .store
            .list_pending_inventory_effects(account_id)
            .await?;
        for effect in effects {
            if self.cancel.is_cancelled() {
                return Err(Error::Closed);
            }
            if let Err(error) = Box::pin(self.process_pending_inventory_effect(effect)).await {
                if self.cancel.is_cancelled() || matches!(error, Error::Closed) || error.is_fenced()
                {
                    return Err(error);
                }
                let _ = Failure::record(error, "pending_inventory_effect");
            }
        }
        Ok(())
    }

    async fn process_pending_inventory_effect(&self, effect: PendingInventoryEffect) -> Result<()> {
        match effect.payload {
            PendingInventoryEffectPayload::MirrorPause {
                workspace_id,
                provider_id,
                account_id,
                item_id,
                expected_config_revision,
            } => {
                self.process_pending_mirror_pause(
                    &effect.effect_key,
                    &workspace_id,
                    &provider_id,
                    &account_id,
                    &item_id,
                    expected_config_revision,
                )
                .await
            }
            PendingInventoryEffectPayload::AutoCancelCandidate {
                workspace_id,
                provider_id,
                artifact,
                account_id,
                collection,
                membership,
                billing_cycle_at_ms,
                route,
                reason_id,
            } => {
                self.process_pending_auto_cancel_candidate(
                    &effect.effect_key,
                    &workspace_id,
                    &provider_id,
                    &artifact,
                    &account_id,
                    &collection,
                    membership,
                    billing_cycle_at_ms,
                    route,
                    reason_id,
                )
                .await
            }
        }
    }

    async fn process_pending_mirror_pause(
        &self,
        effect_key: &str,
        workspace_id: &str,
        provider_id: &str,
        account_id: &str,
        item_id: &str,
        expected_config_revision: u64,
    ) -> Result<()> {
        if !self.store.has_catalog() {
            return Ok(());
        }
        let active_cmd = {
            let _gate = self.store.subscription_gate.lock().await;
            if self
                .store
                .has_valid_association_for_item(workspace_id, provider_id, item_id)
                .await?
            {
                drop(_gate);
                self.store
                    .delete_pending_inventory_effect(provider_id, effect_key)
                    .await?;
                return Ok(());
            }
            let library = self.store.library(workspace_id)?;
            let item = match library.catalog().subscription(item_id.to_owned()).await {
                Ok(item) => item,
                Err(error) if error.code == connectrpc::ErrorCode::NotFound => {
                    drop(_gate);
                    self.store
                        .delete_pending_inventory_effect(provider_id, effect_key)
                        .await?;
                    return Ok(());
                }
                Err(error) => return Err(Error::Catalog(Arc::new(error))),
            };
            // Pause ONLY when provider, account, node, and config revision still match.
            if item.subscription.source_provider != provider_id
                || item.subscription.config.account_ref.as_deref() != Some(account_id)
                || item.subscription.config.execution_node_id != self.store.node_id
                || item.revision != expected_config_revision
            {
                drop(_gate);
                self.store
                    .delete_pending_inventory_effect(provider_id, effect_key)
                    .await?;
                return Ok(());
            }
            let paused_item = if item.subscription.config.enabled {
                let mut paused_config = item.subscription.config.clone();
                paused_config.enabled = false;
                match library
                    .catalog()
                    .update_subscription(
                        Uuid::now_v7().to_string(),
                        item.item_id.clone(),
                        expected_config_revision,
                        paused_config,
                        false,
                    )
                    .await
                {
                    Ok(updated) => updated,
                    Err(error)
                        if matches!(
                            error.code,
                            connectrpc::ErrorCode::Aborted
                                | connectrpc::ErrorCode::FailedPrecondition
                                | connectrpc::ErrorCode::NotFound
                        ) =>
                    {
                        drop(_gate);
                        self.store
                            .delete_pending_inventory_effect(provider_id, effect_key)
                            .await?;
                        return Ok(());
                    }
                    Err(error) => return Err(Error::Catalog(Arc::new(error))),
                }
            } else {
                item
            };
            let runtime = self
                .store
                .observe_subscription(workspace_id, &paused_item, self.store.now_ms())
                .await?;
            self.store.schedule_changed.notify_one();
            runtime.active_command_id
        };
        // Drain any in-flight job AFTER releasing `subscription_gate` so finishing runs
        // cannot deadlock on the gate.
        if let Some(active_cmd) = active_cmd {
            if self.cancel.is_cancelled() {
                return Err(Error::Closed);
            }
            let job_key = store::job_key(&active_cmd)?;
            match self.ingest.cancel_and_wait(&job_key).await {
                Ok(_) | Err(weft_ingest::Error::Job(weft_ingest::jobs::JobError::NotFound)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        self.store
            .delete_pending_inventory_effect(provider_id, effect_key)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn process_pending_auto_cancel_candidate(
        &self,
        effect_key: &str,
        workspace_id: &str,
        provider_id: &str,
        artifact: &str,
        account_id: &str,
        collection: &str,
        membership: wire::Membership,
        billing_cycle_at_ms: i64,
        route: RouteChoice,
        reason_id: Option<String>,
    ) -> Result<()> {
        let account_uuid = Uuid::parse_str(account_id).map_err(|_| Error::Schema)?;
        if self
            .plugins
            .lock()
            .await
            .version(provider_id, artifact)
            .is_none()
        {
            // Startup restoration: provider plugin not yet registered; keep pending for retry.
            return Ok(());
        }
        let session = match self
            .bound_inventory_session(account_uuid, Some((provider_id, artifact)))
            .await
        {
            Ok(session) => session,
            Err(Error::NotFound) => {
                if self.store.inventory_account(account_uuid).await.is_ok() {
                    return Ok(());
                }
                self.store
                    .delete_pending_inventory_effect(provider_id, effect_key)
                    .await?;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let result = self
            .observe_inventory(
                &session,
                InventoryAction::Review {
                    key: membership.key.clone(),
                },
                &route,
            )
            .await?;
        let terms = match result {
            InventoryResult::Review(Some(terms)) => terms,
            InventoryResult::Review(None) => {
                self.store
                    .delete_pending_inventory_effect(provider_id, effect_key)
                    .await?;
                return Ok(());
            }
            _ => return Err(Error::Schema),
        };
        if terms.membership.billing_charge_at_ms() != Some(billing_cycle_at_ms)
            || !terms.accepts_reason(reason_id.as_deref())
        {
            self.store
                .delete_pending_inventory_effect(provider_id, effect_key)
                .await?;
            return Ok(());
        }
        // Rule-created reservations ALWAYS start with `anti_renewal_priority = false`.
        match self
            .store
            .save_auto_cancel_reservation(
                None,
                Some(effect_key),
                &session.access,
                workspace_id,
                Some(collection),
                &terms,
                route,
                reason_id,
                false,
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(Error::Conflict | Error::Invalid(_)) => {
                // Already reserved (including cross-workspace dedup) or permanently ineligible.
                self.store
                    .delete_pending_inventory_effect(provider_id, effect_key)
                    .await
            }
            Err(error) => Err(error),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn reserve_auto_cancel(
        &self,
        command_id: Uuid,
        fingerprint: wire::Digest,
        account_id: Uuid,
        workspace_id: &str,
        collection: Option<&str>,
        key: wire::MembershipKey,
        route: RouteChoice,
        reason_id: Option<String>,
        anti_renewal_priority: bool,
    ) -> Result<InventoryAutoCancelReservation> {
        if let Some(replayed) = self
            .store
            .auto_cancel_command_replay(command_id, &fingerprint)
            .await?
        {
            return Ok(replayed);
        }
        let session = self.inventory_session(account_id).await?;
        let result = self
            .observe_inventory(&session, InventoryAction::Review { key }, &route)
            .await?;
        let InventoryResult::Review(terms) = result else {
            return Err(Error::Schema);
        };
        let terms = terms.ok_or(Error::NotFound)?;
        self.store
            .save_auto_cancel_reservation(
                Some((command_id, fingerprint)),
                None,
                &session.access,
                workspace_id,
                collection,
                &terms,
                route,
                reason_id,
                anti_renewal_priority,
            )
            .await
    }

    pub(super) async fn run_due_auto_cancels(
        &self,
        account_id: Option<Uuid>,
    ) -> Result<AutoCancelTickReport> {
        // Drive any durable pending Mirror pauses / reservation candidates first so restarts
        // recover automatically before evaluating due reservations.
        self.drain_pending_inventory_effects(account_id).await?;

        let mut report = AutoCancelTickReport::default();
        let now_ms = self.store.now_ms();
        let due = self
            .store
            .due_auto_cancel_reservations(account_id, now_ms)
            .await?;
        for (workspace, reservation) in due {
            if self.cancel.is_cancelled() {
                break;
            }
            report.checked += 1;
            if let Err(error) =
                Box::pin(self.step_auto_cancel(&workspace, reservation, &mut report)).await
            {
                if self.cancel.is_cancelled() || matches!(error, Error::Closed) || error.is_fenced()
                {
                    return Err(error);
                }
                let _ = Failure::record(error, "auto_cancel_step");
            }
        }
        Ok(report)
    }

    async fn step_auto_cancel(
        &self,
        workspace: &str,
        reservation: InventoryAutoCancelReservation,
        report: &mut AutoCancelTickReport,
    ) -> Result<()> {
        match reservation.state {
            AutoCancelState::PendingVerification => {
                Box::pin(self.verify_pending_auto_cancel(workspace, &reservation, report)).await?;
                return Ok(());
            }
            AutoCancelState::Completed | AutoCancelState::Revoked | AutoCancelState::Alerted => {
                return Ok(());
            }
            AutoCancelState::Scheduled | AutoCancelState::Pulling | AutoCancelState::Reviewing => {}
        }

        let now_ms = self.store.now_ms();
        if now_ms >= reservation.billing_cycle_at_ms {
            self.store
                .revoke_auto_cancel_reservation(
                    workspace,
                    &reservation.provider_id,
                    &reservation.account_id,
                    &reservation.target_key,
                    &reservation.plan_key,
                    reservation.billing_cycle_at_ms,
                    "billing_cycle_passed",
                )
                .await?;
            report.revoked += 1;
            return Ok(());
        }

        let account_uuid = Uuid::parse_str(&reservation.account_id).map_err(|_| Error::Schema)?;
        // Always-enforced identity, account/credential revision, and observation checks.
        let session = match self
            .bound_inventory_session(
                account_uuid,
                Some((&reservation.provider_id, &reservation.artifact)),
            )
            .await
        {
            Ok(session) => session,
            Err(Error::NotFound) if self.store.inventory_account(account_uuid).await.is_ok() => {
                // A missing artifact is retryable even if registration just completed.
                return Ok(());
            }
            Err(error) if error.is_fenced() => return Err(error),
            Err(error) => {
                self.alert_reservation(
                    workspace,
                    &reservation,
                    &format!("session_unavailable:{}", error.code().as_str()),
                    report,
                )
                .await?;
                return Ok(());
            }
        };
        if session.access.provider.provider_id != reservation.provider_id
            || reservation.account_revision != Some(session.access.account.revision)
            || session.access.credential_revision != reservation.credential_revision
            || session.access.remote_account.key != reservation.remote_account_key
        {
            self.alert_reservation(
                workspace,
                &reservation,
                "account_or_credential_revision_changed",
                report,
            )
            .await?;
            return Ok(());
        }
        let Some(route) = reservation.route.clone() else {
            self.alert_reservation(workspace, &reservation, "missing_route", report)
                .await?;
            return Ok(());
        };
        let Some(membership_key) = reservation.membership_key.clone() else {
            self.alert_reservation(workspace, &reservation, "missing_membership_key", report)
                .await?;
            return Ok(());
        };

        // If the provider supports WhoAmI, verify live remote identity matches reservation.
        if session.client.descriptor().supports_whoami() {
            match self.observe_whoami_identity(&session, &route).await {
                Ok(identity) if identity.remote_account.key == reservation.remote_account_key => {}
                Ok(_) => {
                    self.alert_reservation(
                        workspace,
                        &reservation,
                        "remote_account_swapped",
                        report,
                    )
                    .await?;
                    return Ok(());
                }
                Err(error) => {
                    self.alert_reservation(
                        workspace,
                        &reservation,
                        &format!("whoami_failed:{}", error.code().as_str()),
                        report,
                    )
                    .await?;
                    return Ok(());
                }
            }
        }

        // Check latest local inventory observation for revocation.
        if let Some((present, observed)) = self
            .store
            .latest_observed_membership(
                &reservation.account_id,
                reservation.collection.as_deref(),
                &membership_key,
            )
            .await?
        {
            let revoke_reason = if !present {
                Some("membership_removed")
            } else {
                membership_revocation_reason(&observed, reservation.billing_cycle_at_ms)
            };
            if let Some(reason) = revoke_reason {
                self.store
                    .revoke_auto_cancel_reservation(
                        workspace,
                        &reservation.provider_id,
                        &reservation.account_id,
                        &reservation.target_key,
                        &reservation.plan_key,
                        reservation.billing_cycle_at_ms,
                        reason,
                    )
                    .await?;
                report.revoked += 1;
                return Ok(());
            }
        }

        match reservation.state {
            AutoCancelState::Scheduled => {
                // Pre-check live upstream contract via Review so disabled renewals / rolled cycles
                // revoke cleanly instead of running unnecessary work.
                match self
                    .review_for_auto_cancel(&session, &membership_key, &route, &reservation)
                    .await
                {
                    ReviewCheck::Matches(_) => {}
                    ReviewCheck::Incomplete => return Ok(()),
                    ReviewCheck::Revoke(reason) => {
                        self.store
                            .revoke_auto_cancel_reservation(
                                workspace,
                                &reservation.provider_id,
                                &reservation.account_id,
                                &reservation.target_key,
                                &reservation.plan_key,
                                reservation.billing_cycle_at_ms,
                                reason,
                            )
                            .await?;
                        report.revoked += 1;
                        return Ok(());
                    }
                    ReviewCheck::Alert(reason) => {
                        self.alert_reservation(workspace, &reservation, &reason, report)
                            .await?;
                        return Ok(());
                    }
                }
                let timed_out = now_ms
                    >= reservation
                        .billing_cycle_at_ms
                        .saturating_sub(AUTO_CANCEL_TIMEOUT_MARGIN_MS);
                if timed_out {
                    // Even if the first tick arrives after T-15min, NEVER skip association,
                    // config revision, enabled, or paused-reason verification!
                    let assoc = self
                        .store
                        .find_valid_auto_cancel_association(
                            workspace,
                            &reservation.provider_id,
                            &reservation.account_id,
                            reservation.collection.as_deref(),
                            &reservation.target_key,
                        )
                        .await?;
                    let Some(assoc) = assoc else {
                        self.alert_reservation(
                            workspace,
                            &reservation,
                            "missing_valid_subscription_association",
                            report,
                        )
                        .await?;
                        return Ok(());
                    };
                    let frozen = {
                        let _gate = self.store.subscription_gate.lock().await;
                        let library = match self.store.library(workspace) {
                            Ok(library) => library,
                            Err(_) => {
                                drop(_gate);
                                self.alert_reservation(
                                    workspace,
                                    &reservation,
                                    "workspace_unavailable",
                                    report,
                                )
                                .await?;
                                return Ok(());
                            }
                        };
                        let item = match library.catalog().subscription(assoc.item_id).await {
                            Ok(item) => item,
                            Err(_) => {
                                drop(_gate);
                                self.alert_reservation(
                                    workspace,
                                    &reservation,
                                    "subscription_not_found",
                                    report,
                                )
                                .await?;
                                return Ok(());
                            }
                        };
                        self.store
                            .observe_subscription(workspace, &item, now_ms)
                            .await?;
                        self.store
                            .freeze_auto_cancel_for_timeout_override(workspace, &reservation, &item)
                            .await?
                    };
                    if frozen.state == AutoCancelState::Alerted {
                        report.alerted += 1;
                        return Ok(());
                    }
                    Box::pin(self.handle_pull_timeout(
                        workspace,
                        &frozen,
                        &session,
                        &membership_key,
                        &route,
                        None,
                        report,
                    ))
                    .await?;
                    return Ok(());
                }
                Box::pin(self.begin_or_continue_pull(workspace, &reservation, &session, report))
                    .await?;
            }
            AutoCancelState::Pulling => {
                let live_item = match self.load_frozen_subscription(workspace, &reservation).await {
                    Ok(item) => item,
                    Err(reason) => {
                        self.alert_reservation(workspace, &reservation, &reason, report)
                            .await?;
                        return Ok(());
                    }
                };
                let eval = self
                    .store
                    .evaluate_auto_cancel_pull(
                        self.ingest.jobs(),
                        workspace,
                        &reservation,
                        &live_item,
                    )
                    .await?;
                let cutoff = reservation
                    .billing_cycle_at_ms
                    .saturating_sub(AUTO_CANCEL_TIMEOUT_MARGIN_MS);
                let timed_out = now_ms >= cutoff;
                match eval {
                    PullEvaluation::Settled { finished_at_ms } => {
                        if finished_at_ms >= cutoff {
                            // Durable completion timestamp crossed T-15min: enforce timeout policy.
                            Box::pin(self.handle_pull_timeout(
                                workspace,
                                &reservation,
                                &session,
                                &membership_key,
                                &route,
                                Some("settled_after_timeout_cutoff"),
                                report,
                            ))
                            .await?;
                        } else {
                            let updated = self
                                .store
                                .advance_auto_cancel_pull_progress(
                                    workspace,
                                    &reservation,
                                    Some(finished_at_ms),
                                    Vec::new(),
                                )
                                .await?;
                            Box::pin(self.review_fence_and_send(
                                workspace,
                                &updated,
                                &session,
                                &membership_key,
                                &route,
                                false,
                                Vec::new(),
                                report,
                            ))
                            .await?;
                        }
                    }
                    PullEvaluation::InFlight => {
                        if timed_out {
                            Box::pin(self.handle_pull_timeout(
                                workspace,
                                &reservation,
                                &session,
                                &membership_key,
                                &route,
                                None,
                                report,
                            ))
                            .await?;
                        } else if reservation.pull_command_ids.is_empty() {
                            // Waiting for an unrelated pre-existing job to finish; try admitting
                            // our fresh run once the slot clears.
                            Box::pin(self.begin_or_continue_pull(
                                workspace,
                                &reservation,
                                &session,
                                report,
                            ))
                            .await?;
                        }
                    }
                    PullEvaluation::NeedsNextRetryBatch => {
                        if timed_out {
                            Box::pin(self.handle_pull_timeout(
                                workspace,
                                &reservation,
                                &session,
                                &membership_key,
                                &route,
                                None,
                                report,
                            ))
                            .await?;
                        } else {
                            Box::pin(self.begin_or_continue_pull(
                                workspace,
                                &reservation,
                                &session,
                                report,
                            ))
                            .await?;
                        }
                    }
                    PullEvaluation::NoProgress { .. } => {
                        self.alert_reservation(workspace, &reservation, "no_progress", report)
                            .await?;
                    }
                    PullEvaluation::Failed { reason } => {
                        self.alert_reservation(workspace, &reservation, &reason, report)
                            .await?;
                    }
                    PullEvaluation::Invalidated { reason } => {
                        self.alert_reservation(workspace, &reservation, &reason, report)
                            .await?;
                    }
                }
            }
            AutoCancelState::Reviewing => {
                let timeout_override =
                    !reservation.pull_settled && reservation.anti_renewal_priority;
                let incomplete = reservation.incomplete_items.clone();
                Box::pin(self.review_fence_and_send(
                    workspace,
                    &reservation,
                    &session,
                    &membership_key,
                    &route,
                    timeout_override,
                    incomplete,
                    report,
                ))
                .await?;
            }
            _ => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_pull_timeout(
        &self,
        workspace: &str,
        reservation: &InventoryAutoCancelReservation,
        session: &super::inventory::Session,
        membership_key: &wire::MembershipKey,
        route: &RouteChoice,
        extra_note: Option<&str>,
        report: &mut AutoCancelTickReport,
    ) -> Result<()> {
        if !reservation.anti_renewal_priority {
            self.alert_reservation(workspace, reservation, "timeout_before_settlement", report)
                .await?;
            return Ok(());
        }
        let incomplete = self
            .store
            .collect_auto_cancel_incomplete_items(workspace, reservation, extra_note)
            .await?;
        let updated = self
            .store
            .advance_auto_cancel_pull_progress(workspace, reservation, None, incomplete.clone())
            .await?;
        Box::pin(self.review_fence_and_send(
            workspace,
            &updated,
            session,
            membership_key,
            route,
            true,
            incomplete,
            report,
        ))
        .await
    }

    async fn begin_or_continue_pull(
        &self,
        workspace: &str,
        reservation: &InventoryAutoCancelReservation,
        session: &super::inventory::Session,
        report: &mut AutoCancelTickReport,
    ) -> Result<()> {
        let item_id = if let Some(frozen) = &reservation.subscription_item_id {
            frozen.clone()
        } else {
            let Some(assoc) = self
                .store
                .find_valid_auto_cancel_association(
                    workspace,
                    &reservation.provider_id,
                    &reservation.account_id,
                    reservation.collection.as_deref(),
                    &reservation.target_key,
                )
                .await?
            else {
                self.alert_reservation(
                    workspace,
                    reservation,
                    "missing_valid_subscription_association",
                    report,
                )
                .await?;
                return Ok(());
            };
            assoc.item_id
        };
        let library = self.store.library(workspace)?;
        let _gate = self.store.subscription_gate.lock().await;
        let item = match library.catalog().subscription(item_id).await {
            Ok(item) => item,
            Err(_) => {
                drop(_gate);
                self.alert_reservation(workspace, reservation, "subscription_not_found", report)
                    .await?;
                return Ok(());
            }
        };
        let now_ms = self.store.now_ms();
        self.store
            .observe_subscription(workspace, &item, now_ms)
            .await?;
        let plugin = self
            .plugins
            .lock()
            .await
            .version(
                &session.access.provider.provider_id,
                &session.access.provider.artifact,
            )
            .cloned();
        let Some(plugin) = plugin else {
            // Provider plugin detached/not registered yet; keep retryable rather than alerting.
            drop(_gate);
            return Ok(());
        };
        let target_caps = plugin.metadata.subscription_capabilities(
            item.subscription.kind,
            &item.subscription.external_id.value,
        );
        let (updated, cmd) = self
            .store
            .trigger_auto_cancel_pull(
                workspace,
                reservation,
                &item,
                &plugin.handle.manifest().artifact,
                plugin.metadata.view.as_ref(),
                target_caps,
                now_ms,
            )
            .await?;
        drop(_gate);
        if updated.state == AutoCancelState::Alerted {
            report.alerted += 1;
        } else if cmd.is_some() {
            report.pulls_triggered += 1;
        }
        Ok(())
    }

    async fn load_frozen_subscription(
        &self,
        workspace: &str,
        reservation: &InventoryAutoCancelReservation,
    ) -> std::result::Result<trove_core::library::catalog::SubscriptionItem, String> {
        let Some(item_id) = reservation.subscription_item_id.as_deref() else {
            return Err("missing_frozen_subscription".into());
        };
        let library = self
            .store
            .library(workspace)
            .map_err(|_| "workspace_unavailable".to_owned())?;
        library
            .catalog()
            .subscription(item_id.to_owned())
            .await
            .map_err(|_| "subscription_not_found".to_owned())
    }

    #[allow(clippy::too_many_arguments)]
    async fn review_fence_and_send(
        &self,
        workspace: &str,
        reservation: &InventoryAutoCancelReservation,
        session: &super::inventory::Session,
        membership_key: &wire::MembershipKey,
        route: &RouteChoice,
        timeout_override: bool,
        incomplete_items: Vec<String>,
        report: &mut AutoCancelTickReport,
    ) -> Result<()> {
        // A competing tick may have won the fence while we were settling the pull.
        match reservation.state {
            AutoCancelState::PendingVerification => {
                return self
                    .verify_pending_auto_cancel(workspace, reservation, report)
                    .await;
            }
            AutoCancelState::Completed | AutoCancelState::Revoked | AutoCancelState::Alerted => {
                return Ok(());
            }
            _ => {}
        }
        let reviewed_terms = match self
            .review_for_auto_cancel(session, membership_key, route, reservation)
            .await
        {
            ReviewCheck::Matches(terms) => terms,
            ReviewCheck::Incomplete => return Ok(()),
            ReviewCheck::Revoke(reason) => {
                self.store
                    .revoke_auto_cancel_reservation(
                        workspace,
                        &reservation.provider_id,
                        &reservation.account_id,
                        &reservation.target_key,
                        &reservation.plan_key,
                        reservation.billing_cycle_at_ms,
                        reason,
                    )
                    .await?;
                report.revoked += 1;
                return Ok(());
            }
            ReviewCheck::Alert(reason) => {
                self.alert_reservation(workspace, reservation, &reason, report)
                    .await?;
                return Ok(());
            }
        };

        // Acquire route permit BEFORE the atomic SQL fence so route unavailability never
        // leaves an unnecessary PendingVerification fence.
        let (attempt, context, permit) = self.prepare_inventory(session, route).await?;
        let send_result = async {
            self.verify_session(session, &permit).await?;
            // Execute the single atomic SQL transaction under `subscription_gate`, re-reading
            // live Catalog revision and `now_ms` STRICTLY INSIDE the transaction lock.
            let fence = {
                let _gate = self.store.subscription_gate.lock().await;
                Box::pin(self.store.fence_auto_cancel_for_send(
                    workspace,
                    reservation,
                    &session.access,
                    &reviewed_terms,
                    route,
                    timeout_override,
                    incomplete_items,
                ))
                .await?
            };

            match fence {
                AutoCancelFenceOutcome::AlreadyTerminal(res) => {
                    if res.state == AutoCancelState::Alerted {
                        report.alerted += 1;
                    } else if res.state == AutoCancelState::Revoked {
                        report.revoked += 1;
                    } else if res.state == AutoCancelState::Completed {
                        report.verified += 1;
                    }
                    Ok(None)
                }
                AutoCancelFenceOutcome::VerifyOnly { reservation } => {
                    // Already fenced by a concurrent caller: NEVER send external Cancel!
                    Ok(Some(reservation))
                }
                AutoCancelFenceOutcome::Send {
                    reservation,
                    review,
                    reason,
                } => {
                    let invoked = self
                        .call(
                            &attempt,
                            &permit,
                            session.client.account_inventory(
                                &attempt,
                                wire::InventoryRequest {
                                    access: session.access.clone(),
                                    action: InventoryAction::Cancel {
                                        terms: review.receipt.terms.clone(),
                                        reason,
                                    },
                                },
                                context,
                                Duration::from_secs(30),
                            ),
                        )
                        .await;
                    match invoked {
                        Ok(response)
                            if response.result
                                == InventoryResult::Cancel(
                                    wire::CancellationDispatch::TermsChangedBeforeSend,
                                ) =>
                        {
                            self.store
                                .record_auto_cancel_terms_changed_before_send(
                                    workspace,
                                    &reservation,
                                    review.receipt.preview_id,
                                    &session.access,
                                )
                                .await?;
                            report.alerted += 1;
                            Ok(None)
                        }
                        Ok(response) => {
                            if response.result
                                == InventoryResult::Cancel(wire::CancellationDispatch::Sent)
                            {
                                report.cancels_sent += 1;
                            }
                            Ok(Some(reservation))
                        }
                        Err(error) => {
                            // Lost response or transport error after commit: keep
                            // PendingVerification fence and alert; recovery runs Verify ONLY!
                            let _ = Failure::record(error, "auto_cancel_dispatch_observation");
                            self.store
                                .alert_auto_cancel_reservation(
                                    workspace,
                                    &reservation.provider_id,
                                    &reservation.account_id,
                                    &reservation.target_key,
                                    &reservation.plan_key,
                                    reservation.billing_cycle_at_ms,
                                    "cancel_response_lost_pending_verification",
                                )
                                .await?;
                            report.alerted += 1;
                            Ok(None)
                        }
                    }
                }
            }
        }
        .await;
        let follow_up = Error::combine(send_result, permit.release().await.map_err(Error::from))?;
        if let Some(fenced_res) = follow_up {
            Box::pin(self.verify_pending_auto_cancel(workspace, &fenced_res, report)).await?;
        }
        Ok(())
    }

    async fn verify_pending_auto_cancel(
        &self,
        workspace: &str,
        reservation: &InventoryAutoCancelReservation,
        report: &mut AutoCancelTickReport,
    ) -> Result<()> {
        let Some(preview_str) = &reservation.review_preview_id else {
            self.alert_reservation(
                workspace,
                reservation,
                "missing_preview_id_for_verify",
                report,
            )
            .await?;
            return Ok(());
        };
        let preview_id = Uuid::parse_str(preview_str).map_err(|_| Error::Schema)?;
        let review = match self.store.billing_review(preview_id).await {
            Ok(review) => review,
            Err(error) => {
                self.alert_reservation(
                    workspace,
                    reservation,
                    &format!("verify_review_missing:{}", error.code().as_str()),
                    report,
                )
                .await?;
                return Ok(());
            }
        };
        if review.receipt.state != crate::account_inventory::CancellationState::PendingVerification
        {
            let outcome = match (review.receipt.state, review.receipt.verified.clone()) {
                (crate::account_inventory::CancellationState::RenewalOff, Some(membership)) => {
                    wire::CancellationVerification::RenewalOff { membership }
                }
                (crate::account_inventory::CancellationState::Ended, Some(membership)) => {
                    wire::CancellationVerification::Ended { membership }
                }
                _ => wire::CancellationVerification::Pending,
            };
            let updated = self
                .store
                .record_auto_cancel_verified(
                    workspace,
                    reservation,
                    preview_id,
                    &review.access,
                    outcome,
                )
                .await?;
            if updated.state == AutoCancelState::Completed {
                report.verified += 1;
            } else if updated.state == AutoCancelState::Alerted {
                report.alerted += 1;
            }
            return Ok(());
        }
        let route = reservation
            .route
            .clone()
            .unwrap_or_else(|| review.route.clone());
        // A manual confirmation can win the same cycle's fence on a different
        // artifact. Only the persisted review identifies the dispatch owner.
        let session = match self.billing_session(&review).await {
            Ok(session) => session,
            Err(Error::NotFound)
                if self
                    .store
                    .inventory_account(review.access.account.id)
                    .await
                    .is_ok() =>
            {
                // Startup restoration: provider plugin not yet registered; keep PendingVerification retryable.
                return Ok(());
            }
            Err(error) => {
                self.alert_reservation(
                    workspace,
                    reservation,
                    &format!("verify_session_failed:{}", error.code().as_str()),
                    report,
                )
                .await?;
                return Ok(());
            }
        };
        if session.access.provider != review.access.provider
            || session.access.remote_account != review.access.remote_account
        {
            self.alert_reservation(workspace, reservation, "verify_identity_mismatch", report)
                .await?;
            return Ok(());
        }
        let observed = self
            .observe_inventory(
                &session,
                InventoryAction::Verify {
                    key: review.receipt.terms.membership.key.clone(),
                },
                &route,
            )
            .await;
        match observed {
            Ok(InventoryResult::Verify(outcome)) => {
                let updated = self
                    .store
                    .record_auto_cancel_verified(
                        workspace,
                        reservation,
                        preview_id,
                        &session.access,
                        outcome,
                    )
                    .await?;
                if updated.state == AutoCancelState::Completed {
                    report.verified += 1;
                } else {
                    report.alerted += 1;
                }
            }
            Ok(_) => {
                self.alert_reservation(workspace, reservation, "verify_unexpected_reply", report)
                    .await?;
            }
            Err(error) => {
                let _ = Failure::record(error.clone(), "auto_cancel_verify_failed");
                self.alert_reservation(
                    workspace,
                    reservation,
                    &format!("verify_failed:{}", error.code().as_str()),
                    report,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn review_for_auto_cancel(
        &self,
        session: &super::inventory::Session,
        key: &wire::MembershipKey,
        route: &RouteChoice,
        reservation: &InventoryAutoCancelReservation,
    ) -> ReviewCheck {
        let observed = match self
            .observe_inventory(session, InventoryAction::Review { key: key.clone() }, route)
            .await
        {
            Ok(InventoryResult::Review(terms)) => terms,
            Ok(_) => return ReviewCheck::Alert("review_unexpected_reply".into()),
            Err(error) => {
                return ReviewCheck::Alert(format!("review_failed:{}", error.code().as_str()));
            }
        };
        let Some(terms) = observed else {
            // An unavailable quote does not distinguish missing billing evidence
            // from a stopped contract. Explicit removal or non-renewal in
            // inventory still revokes the reservation before this review.
            return ReviewCheck::Incomplete;
        };
        match terms.membership.billing_charge_at_ms() {
            Some(charge_ms) if charge_ms != reservation.billing_cycle_at_ms => {
                return ReviewCheck::Revoke("billing_cycle_rolled_over");
            }
            None => return ReviewCheck::Incomplete,
            Some(_) => {}
        }
        if terms.membership.paid.is_none()
            || terms.membership.renews.is_none()
            || terms.membership.state == wire::MembershipState::Unknown
        {
            return ReviewCheck::Incomplete;
        }
        match terms_match_reservation(reservation, &terms) {
            Ok(true) => ReviewCheck::Matches(terms),
            Ok(false) => ReviewCheck::Alert("terms_or_price_or_reason_changed".into()),
            Err(_) => ReviewCheck::Alert("terms_validation_error".into()),
        }
    }

    async fn alert_reservation(
        &self,
        workspace: &str,
        reservation: &InventoryAutoCancelReservation,
        alert: &str,
        report: &mut AutoCancelTickReport,
    ) -> Result<()> {
        self.store
            .alert_auto_cancel_reservation(
                workspace,
                &reservation.provider_id,
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
                alert,
            )
            .await?;
        report.alerted += 1;
        Ok(())
    }
}

#[allow(clippy::large_enum_variant)]
enum ReviewCheck {
    // Keep the reservation due for a fresh review on the next tick.
    Incomplete,
    Matches(wire::CancellationTerms),
    Revoke(&'static str),
    Alert(String),
}
