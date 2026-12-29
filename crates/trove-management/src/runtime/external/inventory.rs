use super::*;
use crate::account_inventory as inventory;
use inventory::{Action, BillingReview, BillingUpdate, CancellationReceipt, CancellationState};
use wire::{AccountAccess, InventoryAction, InventoryRequest, InventoryResult};

#[derive(Clone, Debug)]
pub(in crate::runtime) enum PluginInventoryProbe {
    NotRegistered,
    Unavailable,
    MissingCapability,
    Collections(Vec<wire::InventoryCollection>),
}

pub(in crate::runtime) struct RuleCollectionSupport {
    pub plugin_registered: bool,
    pub collection_supported: bool,
    pub supported_collections: Vec<String>,
    pub mismatch_reason: Option<String>,
    pub digest_alert_reason: Option<String>,
}

pub(in crate::runtime) async fn probe_inventory_plugins(
    plugins: &RegisteredPlugins,
    registry: &PluginRegistry,
    providers: &BTreeSet<String>,
    cancel: &CancellationToken,
) -> BTreeMap<String, PluginInventoryProbe> {
    let mut snapshot = Vec::with_capacity(providers.len());
    {
        let table = plugins.lock().await;
        for provider in providers {
            let entry = match table.current.get(provider) {
                None => (provider.clone(), None),
                Some(plugin) => {
                    let healthy = registry.wire(plugin).healthy;
                    let has_action = plugin
                        .handle
                        .manifest()
                        .capabilities
                        .iter()
                        .any(|cap| cap == "action");
                    (
                        provider.clone(),
                        Some((healthy, has_action, plugin.handle.clone())),
                    )
                }
            };
            snapshot.push(entry);
        }
    }
    let probes =
        futures::future::join_all(snapshot.into_iter().map(|(provider, info)| async move {
            let Some((healthy, has_action, handle)) = info else {
                return (provider, PluginInventoryProbe::NotRegistered);
            };
            if !healthy {
                return (provider, PluginInventoryProbe::Unavailable);
            }
            if !has_action {
                return (provider, PluginInventoryProbe::MissingCapability);
            }
            let Ok(attempt) = Attempt::new(Uuid::now_v7().to_string(), 1) else {
                return (provider, PluginInventoryProbe::Unavailable);
            };
            let pending = Client::attach(handle, &attempt, Duration::from_millis(1500));
            tokio::pin!(pending);
            let client = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    attempt.cancel();
                    return (provider, PluginInventoryProbe::Unavailable);
                }
                res = &mut pending => match res {
                    Ok(client) => client,
                    Err(_) => return (provider, PluginInventoryProbe::Unavailable),
                },
            };
            let probe = match client
                .descriptor()
                .capability(wire::Capability::AccountInventory)
            {
                Ok(wire::CapabilitySpec::AccountInventory { collections, .. }) => {
                    PluginInventoryProbe::Collections(collections.clone())
                }
                _ => PluginInventoryProbe::MissingCapability,
            };
            (provider, probe)
        }))
        .await;
    probes.into_iter().collect()
}

pub(in crate::runtime) fn evaluate_rule_collection_support(
    collection: &str,
    has_scheduled_pull: bool,
    last_pull: Option<&str>,
    probe: Option<&PluginInventoryProbe>,
) -> RuleCollectionSupport {
    let last_pull_mismatch = last_pull == Some(inventory::COLLECTION_MISMATCH_STATUS);
    match probe {
        None | Some(PluginInventoryProbe::NotRegistered) => RuleCollectionSupport {
            plugin_registered: false,
            collection_supported: false,
            supported_collections: Vec::new(),
            mismatch_reason: Some("plugin_not_registered".into()),
            digest_alert_reason: last_pull_mismatch
                .then(|| inventory::COLLECTION_MISMATCH_STATUS.to_owned()),
        },
        Some(PluginInventoryProbe::Unavailable) => RuleCollectionSupport {
            plugin_registered: true,
            collection_supported: false,
            supported_collections: Vec::new(),
            mismatch_reason: Some(if last_pull_mismatch {
                inventory::COLLECTION_MISMATCH_STATUS.into()
            } else {
                "plugin_descriptor_unavailable".into()
            }),
            digest_alert_reason: last_pull_mismatch
                .then(|| inventory::COLLECTION_MISMATCH_STATUS.to_owned()),
        },
        Some(PluginInventoryProbe::MissingCapability) => RuleCollectionSupport {
            plugin_registered: true,
            collection_supported: false,
            supported_collections: Vec::new(),
            mismatch_reason: Some("inventory_capability_missing".into()),
            digest_alert_reason: Some("inventory_capability_missing".into()),
        },
        Some(PluginInventoryProbe::Collections(collections)) => {
            let mut supported_collections: Vec<String> = collections
                .iter()
                .filter(|entry| !has_scheduled_pull || entry.mode == wire::InventoryMode::Remote)
                .map(|entry| entry.id.clone())
                .collect();
            supported_collections.sort();
            match collections.iter().find(|entry| entry.id == collection) {
                Some(entry) if !has_scheduled_pull || entry.mode == wire::InventoryMode::Remote => {
                    RuleCollectionSupport {
                        plugin_registered: true,
                        collection_supported: true,
                        supported_collections,
                        mismatch_reason: None,
                        digest_alert_reason: None,
                    }
                }
                Some(_) => RuleCollectionSupport {
                    plugin_registered: true,
                    collection_supported: false,
                    supported_collections,
                    mismatch_reason: Some("collection_not_remote".into()),
                    digest_alert_reason: Some("collection_not_remote".into()),
                },
                None => RuleCollectionSupport {
                    plugin_registered: true,
                    collection_supported: false,
                    supported_collections,
                    mismatch_reason: Some("collection_not_declared".into()),
                    digest_alert_reason: Some("collection_not_declared".into()),
                },
            }
        }
    }
}

fn collection_mismatch_error() -> Error {
    Error::Catalog(Arc::new(weft_core::ConnectError::failed_precondition(
        inventory::COLLECTION_MISMATCH_STATUS,
    )))
}

impl Management {
    pub(in crate::runtime) fn spawn_account_inventory_schedule(
        self: &Arc<Self>,
        stop: CancellationToken,
    ) -> Completion<()> {
        let manager = Arc::downgrade(self);
        let wake = self.store.inventory_wake.clone();
        owned(
            async move {
                let mut timer = tokio::time::interval(Duration::from_secs(2));
                let mut failures = inventory::PullFailures::default();
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        _ = wake.notified() => {},
                        _ = timer.tick() => {},
                    }
                    let Some(manager) = manager.upgrade() else {
                        break;
                    };
                    if let Err(error) =
                        Box::pin(manager.run_due_inventory_pull(&mut failures)).await
                        && !stop.is_cancelled()
                        && !error.is_fenced()
                    {
                        Failure::record(error, "account_inventory_schedule");
                    }
                    let run_bg_auto_cancel = {
                        #[cfg(test)]
                        {
                            !manager
                                .store
                                .background_auto_cancel_paused
                                .load(std::sync::atomic::Ordering::SeqCst)
                        }
                        #[cfg(not(test))]
                        {
                            true
                        }
                    };
                    if run_bg_auto_cancel
                        && let Err(error) = Box::pin(manager.poll_auto_cancel_tick()).await
                        && !matches!(error, Error::Conflict)
                        && !error.is_fenced()
                        && !stop.is_cancelled()
                    {
                        Failure::record(error, "account_inventory_auto_cancel");
                    }
                }
                Ok(())
            },
            "account_inventory_schedule",
            &self.logging,
            self.failures.clone(),
        )
    }

    async fn run_due_inventory_pull(&self, failures: &mut inventory::PullFailures) -> Result<()> {
        let Ok(_work) = self.admit_work() else {
            return Ok(());
        };
        let now = self.store.now_ms();
        let Some(claim) = self.store.claim_inventory_pull(now).await? else {
            return Ok(());
        };
        // Registration can still be restoring retained artifacts at startup.
        // Keep the original command and let other due rules run in the meantime.
        let waiting = match self
            .store
            .inventory_batch_binding(claim.command_id, None)
            .await?
        {
            Some((provider, batch)) if batch.applied_revision.is_none() => {
                let table = self.plugins.lock().await;
                table.version(&provider, &batch.artifact).is_none()
                    && !table.catalogued.contains(&(provider, batch.artifact))
            }
            None => {
                let plugins = self.plugins.lock().await;
                claim
                    .provider_id
                    .as_ref()
                    .is_some_and(|id| !plugins.current.contains_key(id))
            }
            _ => false,
        };
        if waiting {
            return self.store.defer_inventory_pull(&claim, now).await;
        }
        let result = Box::pin(self.run_inventory_pull(&claim)).await;
        if self.is_epoch_stopped() {
            return Ok(());
        }
        let now = self.store.now_ms();
        let (failure, status_override) = match result {
            Ok(()) => {
                failures.record(&claim, None, 0);
                (None, None)
            }
            Err(error) if error.is_fenced() => return Ok(()),
            Err(error) => {
                let code = error.code();
                let after = store::retry::server_wait_ms(&error, now);
                let log = operations::JobLog {
                    job_id: claim.command_id.to_string(),
                    subscription_id: None,
                    provider_id: claim.provider_id.clone().unwrap_or_default(),
                    diagnostics: Some(self.diagnostics.clone()),
                };
                let (_, label) = Failure::record_for(error, "inventory_pull", Some(&log));
                let status_override = (label == inventory::COLLECTION_MISMATCH_DIAGNOSTIC)
                    .then_some(inventory::COLLECTION_MISMATCH_STATUS);
                let fault = store::retry::Fault::classify(code, Some(&label));
                (
                    failures
                        .record(&claim, Some(fault), after)
                        .map(|decision| (code, decision)),
                    status_override,
                )
            }
        };
        self.store
            .complete_inventory_pull_with_status(claim, now, failure, status_override)
            .await
    }

    /// Best-effort read-only `whoami` auto-bind after saving or refreshing credentials.
    /// Runs only when the provider plugin is registered, declares `whoami: true`, and a
    /// route can be resolved (inventory rule route, provider route, or direct if enabled).
    ///
    /// Returns `Err(Error::Conflict)` (fail-closed) when `whoami` proves the saved credential
    /// belongs to a different remote account than an already-bound account; transient transport
    /// errors or unavailable plugins/routes remain non-fatal so offline credential saves work.
    pub(in crate::runtime) async fn try_auto_bind_whoami(&self, account_id: &str) -> Result<()> {
        let Ok(uuid) = Uuid::parse_str(account_id) else {
            return Ok(());
        };
        let Ok((account, _)) = self.store.inventory_account(uuid).await else {
            return Ok(());
        };
        let plugin_registered = self
            .plugins
            .lock()
            .await
            .current
            .contains_key(&account.provider);
        if !plugin_registered || self.routes_runtime().is_none() {
            return Ok(());
        }
        let mut route = self
            .store
            .default_whoami_route(account_id, &account.provider)
            .await
            .ok()
            .flatten();
        if route.is_none()
            && let Ok(catalog) = weft_route::RouteStore::route_catalog(self.platform.as_ref()).await
            && catalog.active.direct_enabled
        {
            route = Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            });
        }
        let Some(route) = route else {
            return Ok(());
        };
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
        let session = match worker.inventory_session(uuid).await {
            Ok(session) => session,
            Err(Error::Conflict) => return Err(Error::Conflict),
            Err(_) => return Ok(()),
        };
        if !session.client.descriptor().supports_whoami() {
            return Ok(());
        }
        match worker.whoami_with_session(session, &route, true).await {
            Ok(_) => Ok(()),
            Err(Error::Conflict) => {
                let _ = Failure::record(Error::Conflict, "credential_whoami_identity_mismatch");
                Err(Error::Conflict)
            }
            Err(error) => {
                let _ = Failure::record(error, "credential_whoami_auto_bind");
                Ok(())
            }
        }
    }

    async fn scheduled_inventory(&self, input: inventory::Command) -> Result<inventory::Reply> {
        let done = self.external_admit(
            input.command_id,
            None,
            wire::digest(&input)?,
            Command::InventoryPull(Box::new(input.action)),
        )?;
        match done.await.map_err(|failure| failure.cause)? {
            Reply::InventoryPull(value) => *value,
            _ => Err(Error::Schema),
        }
    }

    async fn run_inventory_pull(&self, claim: &inventory::PullClaim) -> Result<()> {
        let reply = self
            .scheduled_inventory(inventory::Command {
                command_id: claim.command_id,
                action: Action::Refresh {
                    account_id: claim.account_id,
                    collection: claim.collection.clone(),
                    route: claim.pull.route.clone(),
                    page_size: claim.pull.page_size,
                },
            })
            .await?;
        let inventory::Reply::Batch(batch) = reply else {
            return Err(Error::Schema);
        };
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        if batch.failure.is_some() {
            return Err(Error::Conflict);
        }
        self.scheduled_inventory(inventory::Command {
            command_id: Uuid::now_v7(),
            action: Action::Apply {
                batch_id: batch.batch_id,
                base_revision: batch.base_revision,
            },
        })
        .await?;
        Ok(())
    }

    pub(in crate::runtime) async fn inventory_rule_alerts(
        &self,
        workspace: Option<&str>,
    ) -> Result<Vec<InventoryRuleAlert>> {
        let rows = self
            .store
            .list_persisted_inventory_rules(None, workspace, false)
            .await?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let providers: BTreeSet<String> = rows
            .iter()
            .filter(|row| !row.provider_id.is_empty())
            .map(|row| row.provider_id.clone())
            .collect();
        let probes =
            probe_inventory_plugins(&self.plugins, &self.registry, &providers, &self.stop).await;
        let mut alerts = Vec::new();
        for row in rows {
            let support = evaluate_rule_collection_support(
                &row.collection,
                row.rule.pull.is_some(),
                row.last_pull.as_deref(),
                probes.get(&row.provider_id),
            );
            if let Some(reason) = support.digest_alert_reason {
                alerts.push(InventoryRuleAlert {
                    account_id: row.account_id.to_string(),
                    provider_id: row.provider_id,
                    collection: row.collection,
                    enabled: row.rule.enabled,
                    last_pull: row.last_pull,
                    reason,
                    supported_collections: support.supported_collections,
                    ..Default::default()
                });
            }
        }
        Ok(alerts)
    }

    pub async fn account_inventory(
        &self,
        input: inventory::Command,
    ) -> std::result::Result<inventory::Reply, Failure> {
        let result = || {
            let fingerprint = wire::digest(&input)?;
            self.external_admit(
                input.command_id,
                None,
                fingerprint,
                Command::AccountInventory(Box::new(input.action)),
            )
        };
        match result()
            .map_err(|error| Failure::record(error, "account_inventory_admit"))?
            .await?
        {
            Reply::AccountInventory(value) => *value,
            _ => Err(Failure::record(Error::Schema, "account_inventory_reply")),
        }
    }
}

pub(super) struct Session {
    pub(super) access: AccountAccess,
    pub(super) credentials: store::CredentialSnapshot,
    pub(super) client: Client,
}

enum PullSession {
    Open(Session),
    Finished(inventory::BatchReceipt),
}

impl Worker {
    pub(super) async fn account_inventory(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        action: Action,
    ) -> Result<inventory::Reply> {
        use inventory::Reply as R;
        match action {
            Action::Describe { account_id } => {
                let session = self.inventory_session(account_id).await?;
                Ok(R::Capabilities(session.client.descriptor().clone()))
            }
            Action::Refresh {
                account_id,
                collection,
                page_size,
                route,
            } => {
                Box::pin(self.refresh(id, fingerprint, account_id, &collection, page_size, &route))
                    .await
                    .map(R::Batch)
            }
            Action::Candidates {
                account_id,
                collection,
                rows,
            } => self
                .candidates(id, fingerprint, account_id, &collection, rows)
                .await
                .map(R::Batch),
            Action::GetBatch { batch_id } => {
                self.store.inventory_batch(batch_id).await.map(R::Batch)
            }
            Action::Preview {
                batch_id,
                base_revision,
                after,
                limit,
            } => Box::pin(
                self.store
                    .preview_inventory(batch_id, base_revision, after, limit),
            )
            .await
            .map(R::Preview),
            Action::SetRule {
                account_id,
                collection,
                expected_revision,
                rule,
            } => {
                Box::pin(self.set_inventory_rule(account_id, &collection, expected_revision, *rule))
                    .await
                    .map(Box::new)
                    .map(R::Rule)
            }
            Action::GetRule {
                account_id,
                collection,
            } => self
                .store
                .inventory_rule(account_id, &collection)
                .await
                .map(Box::new)
                .map(R::Rule),
            Action::ListRules { account_id } => Box::pin(self.list_inventory_rules(account_id))
                .await
                .map(R::Rules),
            Action::DeleteRule {
                account_id,
                collection,
                expected_revision,
            } => {
                let _gate = self.store.subscription_gate.lock().await;
                Box::pin(self.store.delete_inventory_rule(
                    account_id,
                    &collection,
                    expected_revision,
                ))
                .await?;
                Ok(R::RuleDeleted)
            }
            Action::ListAssociations {
                account_id,
                collection,
            } => self
                .store
                .list_inventory_association_meta(&account_id.to_string(), Some(&collection))
                .await
                .map(R::Associations),
            Action::Apply {
                batch_id,
                base_revision,
            } => Box::pin(self.apply_inventory(batch_id, base_revision))
                .await
                .map(R::Batch),
            Action::List {
                account_id,
                collection,
                after,
                limit,
            } => self
                .store
                .list_inventory(account_id, &collection, after, limit)
                .await
                .map(R::Observations),
            Action::GrantRead {
                account_id,
                collection,
            } => Box::pin(self.store.grant_inventory_read(id, account_id, &collection))
                .await
                .map(R::ReadCredential),
            Action::RevokeRead {
                account_id,
                collection,
            } => {
                Box::pin(
                    self.store
                        .revoke_inventory_read(id, account_id, &collection),
                )
                .await?;
                Ok(R::ReadRevoked)
            }
            Action::ReviewCancellation {
                account_id,
                key,
                route,
            } => self
                .review_cancellation(id, account_id, key, route)
                .await
                .map(|receipt| R::Cancellation(Box::new(receipt))),
            Action::ConfirmCancellation {
                preview_id,
                digest,
                reason,
            } => Box::pin(self.confirm_cancellation(id, fingerprint, preview_id, &digest, reason))
                .await
                .map(|receipt| R::Cancellation(Box::new(receipt))),
            Action::VerifyCancellation { preview_id, route } => {
                let review = self.store.billing_review(preview_id).await?;
                Box::pin(self.verify_cancellation(review, &route))
                    .await
                    .map(|receipt| R::Cancellation(Box::new(receipt)))
            }
            Action::GetCancellation { preview_id } => self
                .store
                .billing_review(preview_id)
                .await
                .map(|value| R::Cancellation(Box::new(value.receipt))),
            Action::WhoAmI {
                account_id,
                route,
                auto_bind,
            } => Box::pin(self.whoami(account_id, &route, auto_bind))
                .await
                .map(R::WhoAmI),
            Action::ConfirmInventoryIdentity {
                account_id,
                route,
                expected_account_revision,
                expected_credential_revision,
                expected_remote_id,
            } => {
                let session = self.inventory_session(account_id).await?;
                let access = &session.access;
                if access.account.revision != expected_account_revision
                    || access.credential_revision != expected_credential_revision
                {
                    return Err(Error::Conflict);
                }
                let verified = Box::pin(self.observe_whoami_identity(&session, &route)).await?;
                if verified.remote_account.key != expected_remote_id {
                    return Err(Error::Conflict);
                }
                let bound = Box::pin(
                    self.store
                        .confirm_inventory_identity(access, &expected_remote_id),
                )
                .await?;
                Ok(R::WhoAmI(inventory::WhoAmIReceipt {
                    account_id,
                    account_revision: expected_account_revision,
                    remote_account: verified.remote_account,
                    display_name: verified.display_name,
                    handle: verified.handle,
                    bound,
                    previous_remote_id: None,
                }))
            }
            Action::ReserveAutoCancel {
                account_id,
                workspace_id,
                collection,
                key,
                route,
                reason_id,
                anti_renewal_priority,
            } => Box::pin(self.reserve_auto_cancel(
                id,
                fingerprint,
                account_id,
                &workspace_id,
                collection.as_deref(),
                key,
                route,
                reason_id,
                anti_renewal_priority,
            ))
            .await
            .map(Box::new)
            .map(R::AutoCancel),
            Action::ConfigureAutoCancel {
                account_id,
                workspace_id,
                provider_id,
                target_key,
                plan_key,
                billing_cycle_at_ms,
                route,
                reason_id,
                anti_renewal_priority,
            } => self
                .store
                .configure_auto_cancel_reservation(
                    id,
                    fingerprint,
                    &workspace_id,
                    &provider_id,
                    account_id,
                    &target_key,
                    &plan_key,
                    billing_cycle_at_ms,
                    reason_id,
                    route,
                    anti_renewal_priority,
                )
                .await
                .map(Box::new)
                .map(R::AutoCancel),
            Action::RevokeAutoCancel {
                account_id,
                workspace_id,
                provider_id,
                target_key,
                plan_key,
                billing_cycle_at_ms,
            } => self
                .store
                .revoke_auto_cancel_reservation(
                    &workspace_id,
                    &provider_id,
                    &account_id.to_string(),
                    &target_key,
                    &plan_key,
                    billing_cycle_at_ms,
                    "manual_revoke",
                )
                .await
                .map(Box::new)
                .map(R::AutoCancel),
            Action::ListAutoCancels {
                account_id,
                workspace_id,
            } => self
                .store
                .list_auto_cancels(account_id, workspace_id.as_deref())
                .await
                .map(R::AutoCancels),
            Action::RunAutoCancelCheck { account_id } => {
                Box::pin(self.run_due_auto_cancels(account_id))
                    .await
                    .map(R::AutoCancelTick)
            }
        }
    }

    async fn list_inventory_rules(
        &self,
        account_id: Option<Uuid>,
    ) -> Result<Vec<inventory::InventoryRuleSummary>> {
        let rows = self
            .store
            .list_persisted_inventory_rules(account_id, None, true)
            .await?;
        let providers: BTreeSet<String> = rows
            .iter()
            .filter(|row| !row.provider_id.is_empty())
            .map(|row| row.provider_id.clone())
            .collect();
        let probes =
            probe_inventory_plugins(&self.plugins, &self.registry, &providers, &self.cancel).await;
        Ok(rows
            .into_iter()
            .map(|row| {
                let support = evaluate_rule_collection_support(
                    &row.collection,
                    row.rule.pull.is_some(),
                    row.last_pull.as_deref(),
                    probes.get(&row.provider_id),
                );
                inventory::InventoryRuleSummary {
                    account_id: row.account_id,
                    provider_id: row.provider_id,
                    workspace_id: row.workspace_id,
                    collection: row.collection,
                    revision: row.revision,
                    enabled: row.rule.enabled,
                    pull: row.rule.pull,
                    last_pull: row.last_pull,
                    next_pull_at_ms: row.next_pull_at_ms,
                    pull_in_flight: row.pull_in_flight,
                    plugin_registered: support.plugin_registered,
                    collection_supported: support.collection_supported,
                    supported_collections: support.supported_collections,
                    mismatch_reason: support.mismatch_reason,
                    active_auto_cancel_count: row.active_auto_cancel_count,
                    pending_billing_fence_count: row.pending_billing_fence_count,
                }
            })
            .collect())
    }

    async fn set_inventory_rule(
        &self,
        account_id: Uuid,
        collection: &str,
        expected_revision: u64,
        rule: inventory::PublicationRule,
    ) -> Result<inventory::RuleReceipt> {
        let can_disable_existing = !rule.enabled && expected_revision > 0;
        let session = match self.inventory_session(account_id).await {
            Ok(session) => session,
            Err(Error::NotFound) if can_disable_existing => {
                let (account, credentials) = self.store.inventory_account(account_id).await?;
                let access = AccountAccess {
                    provider: wire::ProviderIdentity {
                        provider_id: account.provider,
                        artifact: "unregistered".into(),
                    },
                    account: wire::RecordRef {
                        id: account_id,
                        revision: credentials.account_revision,
                    },
                    credential_revision: credentials.credential_revision,
                    remote_account: wire::TypedRef {
                        format: wire::Format {
                            name: "account".into(),
                            version: 1,
                        },
                        key: account.remote_id,
                    },
                };
                let _gate = self.store.subscription_gate.lock().await;
                return self
                    .store
                    .set_inventory_rule_checked(&access, collection, expected_revision, rule, true)
                    .await;
            }
            Err(Error::IntegrationProtocol(err))
                if can_disable_existing && matches!(err.as_ref(), wire::Error::Unsupported(_)) =>
            {
                let (account, credentials) = self.store.inventory_account(account_id).await?;
                let access = AccountAccess {
                    provider: wire::ProviderIdentity {
                        provider_id: account.provider,
                        artifact: "unsupported".into(),
                    },
                    account: wire::RecordRef {
                        id: account_id,
                        revision: credentials.account_revision,
                    },
                    credential_revision: credentials.credential_revision,
                    remote_account: wire::TypedRef {
                        format: wire::Format {
                            name: "account".into(),
                            version: 1,
                        },
                        key: account.remote_id,
                    },
                };
                let _gate = self.store.subscription_gate.lock().await;
                return self
                    .store
                    .set_inventory_rule_checked(&access, collection, expected_revision, rule, true)
                    .await;
            }
            Err(error) => return Err(error),
        };
        let wire::CapabilitySpec::AccountInventory { collections, .. } = session
            .client
            .descriptor()
            .capability(wire::Capability::AccountInventory)?
        else {
            return Err(Error::Schema);
        };
        let collection_supported = collections.iter().any(|entry| {
            entry.id == collection
                && (rule.pull.is_none() || entry.mode == wire::InventoryMode::Remote)
        });
        if !collection_supported {
            if can_disable_existing {
                let _gate = self.store.subscription_gate.lock().await;
                return self
                    .store
                    .set_inventory_rule_checked(
                        &session.access,
                        collection,
                        expected_revision,
                        rule,
                        true,
                    )
                    .await;
            }
            return Err(Error::Invalid("unknown inventory rule collection"));
        }
        let metadata = self
            .plugins
            .lock()
            .await
            .version(
                &session.access.provider.provider_id,
                &session.access.provider.artifact,
            )
            .map(|plugin| plugin.metadata.clone());
        if rule.subscription.initial_window.is_some()
            || rule.subscription.filters.video_quality.is_some()
        {
            let Some(metadata) = metadata.as_ref() else {
                return Err(Error::Invalid(
                    "provider plugin does not declare support for requested subscription options",
                ));
            };
            if !rule.include_targets.is_empty() {
                for target in &rule.include_targets {
                    let mut effective_subscription = rule.subscription.clone();
                    if !effective_subscription.manual_only
                        && metadata
                            .subscription_capabilities(rule.kind, target)
                            .is_some_and(|caps| caps.manual_only)
                    {
                        effective_subscription.manual_only = true;
                    }
                    metadata
                        .validate_subscription_config(rule.kind, target, &effective_subscription)
                        .map_err(|error| Error::Catalog(Arc::new(error)))?;
                }
            } else {
                // Validate against concrete target rules declared for this kind; per-target
                // prefix validation is enforced again when publishing each concrete observation.
                if let Some(window) = &rule.subscription.initial_window {
                    window
                        .validate()
                        .map_err(|error| Error::Catalog(Arc::new(error)))?;
                }
                let matching_kind: Vec<_> = metadata
                    .subscriptions
                    .as_ref()
                    .into_iter()
                    .flat_map(|subs| subs.targets.iter())
                    .filter(|caps| caps.kind == rule.kind)
                    .collect();
                let supported = matching_kind.iter().any(|caps| {
                    rule.subscription
                        .initial_window
                        .as_ref()
                        .is_none_or(|window| caps.supports_initial_window(window))
                        && rule
                            .subscription
                            .filters
                            .video_quality
                            .is_none_or(|quality| caps.supports_video_quality(quality))
                });
                if !supported {
                    return Err(Error::Invalid(
                        "provider target does not support requested subscription options",
                    ));
                }
            }
        }
        let _gate = self.store.subscription_gate.lock().await;
        self.store
            .set_inventory_rule(&session.access, collection, expected_revision, rule)
            .await
    }

    async fn apply_inventory(
        &self,
        batch_id: Uuid,
        base_revision: u64,
    ) -> Result<inventory::BatchReceipt> {
        let receipt = {
            let _gate = self.store.subscription_gate.lock().await;
            let (provider_id, batch) = self
                .store
                .inventory_batch_binding(batch_id, None)
                .await?
                .ok_or(Error::NotFound)?;
            // Publication drafts are already durable after Apply. Replaying
            // their publication must still work after the artifact retires.
            let metadata = if batch.applied_revision.is_some() {
                None
            } else {
                Some(
                    self.plugins
                        .lock()
                        .await
                        .version(&provider_id, &batch.artifact)
                        .ok_or(Error::NotFound)?
                        .metadata
                        .clone(),
                )
            };
            let receipt = Box::pin(self.store.apply_inventory_with_metadata(
                batch_id,
                base_revision,
                metadata.as_ref(),
            ))
            .await?;
            Box::pin(self.store.publish_inventory(batch_id, &self.cancel)).await?;
            receipt
        };
        // Drive durable pending effects (Mirror cascade pauses + auto-cancel reservation
        // candidates) that were persisted atomically inside `apply_inventory_with_metadata`.
        Box::pin(self.drain_pending_inventory_effects(Some(receipt.account_id))).await?;
        Ok(receipt)
    }

    pub(super) async fn whoami(
        &self,
        account_id: Uuid,
        route: &RouteChoice,
        auto_bind: bool,
    ) -> Result<inventory::WhoAmIReceipt> {
        let session = self.inventory_session(account_id).await?;
        self.whoami_with_session(session, route, auto_bind).await
    }

    pub(super) async fn whoami_with_session(
        &self,
        session: Session,
        route: &RouteChoice,
        auto_bind: bool,
    ) -> Result<inventory::WhoAmIReceipt> {
        let identity = self.observe_whoami_identity(&session, route).await?;
        let (account_revision, bound, previous_remote_id) =
            if identity.remote_account.key == session.access.remote_account.key {
                self.store
                    .record_whoami_verified(
                        session.access.account.id,
                        session.access.account.revision,
                        session.access.credential_revision,
                        &identity.remote_account.key,
                    )
                    .await?;
                (session.access.account.revision, false, None)
            } else if auto_bind {
                match self
                    .store
                    .bind_account_remote_id(
                        session.access.account.id,
                        session.access.account.revision,
                        session.access.credential_revision,
                        &identity.remote_account.key,
                    )
                    .await
                {
                    Ok((next_rev, prev)) => (next_rev, prev.is_some(), prev),
                    Err(Error::Conflict) => {
                        self.store
                            .record_whoami_identity_mismatch(
                                session.access.account.id,
                                session.access.credential_revision,
                            )
                            .await?;
                        return Err(Error::Conflict);
                    }
                    Err(error) => return Err(error),
                }
            } else {
                (session.access.account.revision, false, None)
            };
        Ok(inventory::WhoAmIReceipt {
            account_id: session.access.account.id,
            account_revision,
            remote_account: identity.remote_account,
            display_name: identity.display_name,
            handle: identity.handle,
            bound,
            previous_remote_id,
        })
    }

    pub(super) async fn observe_whoami_identity(
        &self,
        session: &Session,
        route: &RouteChoice,
    ) -> Result<wire::AccountIdentity> {
        if !session.client.descriptor().supports_whoami() {
            return Err(Error::Invalid("provider does not support whoami"));
        }
        let result = self
            .observe_inventory(session, InventoryAction::WhoAmI, route)
            .await?;
        let InventoryResult::WhoAmI(identity) = result else {
            return Err(Error::Schema);
        };
        Ok(identity)
    }

    pub(super) async fn inventory_session(&self, id: Uuid) -> Result<Session> {
        self.bound_inventory_session(id, None).await
    }

    pub(super) async fn bound_inventory_session(
        &self,
        id: Uuid,
        binding: Option<(&str, &str)>,
    ) -> Result<Session> {
        let (account, credentials) = self.store.inventory_account(id).await?;
        if let Some((provider, _)) = binding
            && provider != account.provider
        {
            return Err(Error::Conflict);
        }
        let client = self
            .bound_client(&account.provider, binding.map(|(_, artifact)| artifact))
            .await?;
        let descriptor = client.descriptor();
        descriptor.capability(wire::Capability::AccountInventory)?;
        let access = AccountAccess {
            provider: descriptor.provider.clone(),
            account: wire::RecordRef {
                id,
                revision: credentials.account_revision,
            },
            credential_revision: credentials.credential_revision,
            remote_account: wire::TypedRef {
                format: descriptor.account_format.clone(),
                key: account.remote_id,
            },
        };
        Ok(Session {
            access,
            credentials,
            client,
        })
    }

    pub(super) async fn billing_session(&self, review: &BillingReview) -> Result<Session> {
        let provider = &review.access.provider;
        self.bound_inventory_session(
            review.access.account.id,
            Some((&provider.provider_id, &provider.artifact)),
        )
        .await
    }

    async fn pull_session(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        account_id: Uuid,
    ) -> Result<PullSession> {
        let prior = self
            .store
            .inventory_batch_binding(id, Some(fingerprint))
            .await?;
        let session = match prior {
            Some((_, batch)) if batch.finished => return Ok(PullSession::Finished(batch)),
            Some((provider, batch)) => {
                self.bound_inventory_session(account_id, Some((&provider, &batch.artifact)))
                    .await?
            }
            None => self.inventory_session(account_id).await?,
        };
        Ok(PullSession::Open(session))
    }

    pub(super) async fn prepare_inventory(
        &self,
        session: &Session,
        route: &RouteChoice,
    ) -> Result<(Attempt, Vec<u8>, RoutePermit)> {
        let attempt = Attempt::new(Uuid::now_v7().to_string(), 1)?;
        attempt.bind_account_ref(Some(&session.access.account.id.to_string()))?;
        let (context, permit) = self
            .route_context(
                &session.access.provider.provider_id,
                store::json_context(&session.credentials.payload)?,
                route,
                attempt.invocation(),
                self.cancel.clone(),
            )
            .await?;
        Ok((attempt, context, permit))
    }

    pub(super) async fn verify_session(
        &self,
        session: &Session,
        permit: &RoutePermit,
    ) -> Result<()> {
        if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
            return Err(Error::Closed);
        }
        let (current, credentials) = self
            .store
            .inventory_account(session.access.account.id)
            .await?;
        if credentials != session.credentials
            || current.remote_id != session.access.remote_account.key
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(super) async fn observe_inventory(
        &self,
        session: &Session,
        action: InventoryAction,
        route: &RouteChoice,
    ) -> Result<InventoryResult> {
        let (attempt, context, permit) = self.prepare_inventory(session, route).await?;
        let result = async {
            self.verify_session(session, &permit).await?;
            let response = self
                .call(
                    &attempt,
                    &permit,
                    session.client.account_inventory(
                        &attempt,
                        InventoryRequest {
                            access: session.access.clone(),
                            action,
                        },
                        context,
                        Duration::from_secs(30),
                    ),
                )
                .await?;
            self.verify_session(session, &permit).await?;
            Ok(response.result)
        }
        .await;
        Error::combine(result, permit.release().await.map_err(Error::from))
    }

    async fn refresh(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        account_id: Uuid,
        collection: &str,
        limit: u32,
        route: &RouteChoice,
    ) -> Result<inventory::BatchReceipt> {
        inventory::collection_id(collection)?;
        let session = match self.pull_session(id, fingerprint, account_id).await {
            Ok(PullSession::Open(session)) => session,
            Ok(PullSession::Finished(receipt)) => return Ok(receipt),
            Err(Error::IntegrationProtocol(err))
                if matches!(err.as_ref(), wire::Error::Unsupported(_)) =>
            {
                if let Ok((account, _)) = self.store.inventory_account(account_id).await {
                    tracing::warn!(
                        target: "trove::management",
                        provider_id = %account.provider,
                        collection = %collection,
                        reason = inventory::COLLECTION_MISMATCH_STATUS,
                        diagnostic_label = inventory::COLLECTION_MISMATCH_DIAGNOSTIC,
                        "inventory refresh rejected: plugin does not declare account_inventory capability"
                    );
                }
                if !self
                    .store
                    .is_scheduled_inventory_pull(id, account_id, collection)
                    .await?
                {
                    self.store
                        .record_inventory_rule_collection_mismatch(account_id, collection, false)
                        .await?;
                }
                return Err(collection_mismatch_error());
            }
            Err(error) => return Err(error),
        };
        let wire::CapabilitySpec::AccountInventory { collections, .. } = session
            .client
            .descriptor()
            .capability(wire::Capability::AccountInventory)?
        else {
            return Err(Error::Schema);
        };
        let is_scheduled = self
            .store
            .is_scheduled_inventory_pull(id, account_id, collection)
            .await?;
        match collections.iter().find(|entry| entry.id == collection) {
            Some(entry) if entry.mode == wire::InventoryMode::Remote => {}
            Some(_) => {
                // Only mark a rule collection mismatch when the rule itself is configured for
                // scheduled remote pulls. A manual Refresh against a valid unscheduled
                // CandidateOnly rule fails without corrupting the rule's `last_pull` status.
                let rule_expects_remote = is_scheduled
                    || self
                        .store
                        .inventory_rule(account_id, collection)
                        .await
                        .ok()
                        .is_some_and(|receipt| receipt.rule.pull.is_some());
                if rule_expects_remote {
                    tracing::warn!(
                        target: "trove::management",
                        provider_id = %session.access.provider.provider_id,
                        collection = %collection,
                        reason = inventory::COLLECTION_MISMATCH_STATUS,
                        detail = "collection_not_remote",
                        diagnostic_label = inventory::COLLECTION_MISMATCH_DIAGNOSTIC,
                        "inventory refresh rejected: collection mismatches plugin descriptor"
                    );
                    if !is_scheduled {
                        self.store
                            .record_inventory_rule_collection_mismatch(account_id, collection, true)
                            .await?;
                    }
                    return Err(collection_mismatch_error());
                }
                return Err(Error::IntegrationProtocol(Arc::new(
                    wire::Error::Unsupported("remote inventory collection or page limit"),
                )));
            }
            None => {
                tracing::warn!(
                    target: "trove::management",
                    provider_id = %session.access.provider.provider_id,
                    collection = %collection,
                    reason = inventory::COLLECTION_MISMATCH_STATUS,
                    detail = "collection_not_declared",
                    diagnostic_label = inventory::COLLECTION_MISMATCH_DIAGNOSTIC,
                    "inventory refresh rejected: collection mismatches plugin descriptor"
                );
                if !is_scheduled {
                    self.store
                        .record_inventory_rule_collection_mismatch(account_id, collection, false)
                        .await?;
                }
                return Err(collection_mismatch_error());
            }
        }
        let action = InventoryAction::Page {
            collection: collection.into(),
            after: None,
            limit,
        };
        wire::validate_request(
            &wire::Request::AccountInventory(InventoryRequest {
                access: session.access.clone(),
                action,
            }),
            session.client.descriptor(),
        )?;
        let (existing, start) = self
            .store
            .begin_inventory(id, fingerprint, &session.access, collection)
            .await?;
        if !start {
            return Ok(existing);
        }
        let result = self
            .read_inventory_pages(id, &session, collection, limit, route)
            .await;
        match result {
            Ok(complete) => self.store.seal_inventory(id, complete, None).await,
            Err(error) => {
                // Preserve the typed failure and never apply a failed scheduled
                // snapshot. Its staged pages are released with the claim.
                if self
                    .store
                    .is_scheduled_inventory_pull(id, account_id, collection)
                    .await?
                {
                    return Err(error);
                }
                let receipt = self
                    .store
                    .seal_inventory(id, false, Some(error.code().as_str()))
                    .await?;
                // A manual refresh returns the sealed batch, so its error bypasses the owner.
                Failure::record(error, "account_inventory");
                Ok(receipt)
            }
        }
    }

    async fn read_inventory_pages(
        &self,
        id: Uuid,
        session: &Session,
        collection: &str,
        limit: u32,
        route: &RouteChoice,
    ) -> Result<bool> {
        let mut after = None;
        let mut proof = None;
        let mut cursors = std::collections::BTreeSet::new();
        loop {
            let page = self
                .observe_inventory(
                    session,
                    InventoryAction::Page {
                        collection: collection.into(),
                        after: after.clone(),
                        limit,
                    },
                    route,
                )
                .await?;
            let InventoryResult::Page(page) = page else {
                return Err(Error::Schema);
            };
            if after.is_none() {
                proof = page.snapshot;
            } else if page.snapshot != proof {
                return Err(Error::Conflict);
            }
            if let Some(next) = &page.next
                && !cursors.insert(next.clone())
            {
                return Err(Error::Conflict);
            }
            self.store
                .stage_inventory_page(id, &session.access, page.rows)
                .await?;
            if page.next.is_none() {
                if proof.is_some() {
                    Box::pin(self.verify_remaining_access(id, session, route)).await?;
                }
                return Ok(proof.is_some());
            }
            after = page.next;
        }
    }

    // A complete list of recurring plans can omit paid access that outlives
    // renewal. Only keep a previously present contract on fresh, bounded proof.
    async fn verify_remaining_access(
        &self,
        id: Uuid,
        session: &Session,
        route: &RouteChoice,
    ) -> Result<()> {
        if !matches!(
            session
                .client
                .descriptor()
                .capability(wire::Capability::AccountInventory)?,
            wire::CapabilitySpec::AccountInventory {
                cancellation: true,
                ..
            }
        ) {
            return Ok(());
        }
        let prior = self
            .store
            .missing_paid_memberships(id, &session.access)
            .await?;
        let mut retained = vec![];
        for old in prior {
            let result = self
                .observe_inventory(
                    session,
                    InventoryAction::Verify {
                        key: old.key.clone(),
                    },
                    route,
                )
                .await?;
            if let InventoryResult::Verify(wire::CancellationVerification::RenewalOff {
                membership,
            }) = result
                && membership.key == old.key
                && membership.state == wire::MembershipState::Active
                && membership.paid == Some(true)
                && membership.renews == Some(false)
                && membership.renews_at_ms.is_none()
                && let Some(end) = membership.expires_at_ms
                && end > self.store.now_ms()
                && old.expires_at_ms.is_none_or(|previous| end <= previous)
            {
                retained.push(wire::InventoryObservation::Membership { membership });
            }
        }
        if !retained.is_empty() {
            self.store
                .stage_inventory_page(id, &session.access, retained)
                .await?;
        }
        Ok(())
    }

    async fn candidates(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        account_id: Uuid,
        collection: &str,
        rows: Vec<wire::InventoryObservation>,
    ) -> Result<inventory::BatchReceipt> {
        if rows.len() > wire::MAX_PAGE_ROWS {
            return Err(Error::Capacity);
        }
        let session = match self.pull_session(id, fingerprint, account_id).await? {
            PullSession::Open(session) => session,
            PullSession::Finished(receipt) => return Ok(receipt),
        };
        let spec = session
            .client
            .descriptor()
            .capability(wire::Capability::AccountInventory)?;
        let wire::CapabilitySpec::AccountInventory { collections, .. } = spec else {
            return Err(Error::Schema);
        };
        if !collections
            .iter()
            .any(|entry| entry.id == collection && entry.mode == wire::InventoryMode::CandidateOnly)
        {
            return Err(Error::Invalid("candidate-only collection required"));
        }
        for row in &rows {
            if !matches!(row, wire::InventoryObservation::Follow { .. }) {
                return Err(Error::Invalid(
                    "candidates require public target identities",
                ));
            }
            wire::validate_inventory_observation(row, spec)?;
            if row.target().format != session.client.descriptor().identity_format {
                return Err(Error::Invalid("candidate target format differs"));
            }
        }
        let (existing, start) = self
            .store
            .begin_inventory(id, fingerprint, &session.access, collection)
            .await?;
        if !start {
            return Ok(existing);
        }
        self.store
            .stage_inventory_page(id, &session.access, rows)
            .await?;
        self.store.seal_inventory(id, false, None).await
    }

    async fn review_cancellation(
        &self,
        id: Uuid,
        account_id: Uuid,
        key: wire::MembershipKey,
        route: RouteChoice,
    ) -> Result<CancellationReceipt> {
        match self.store.billing_review(id).await {
            Ok(review) => {
                if review.access.account.id != account_id
                    || review.route != route
                    || review.receipt.terms.membership.key != key
                {
                    return Err(Error::Conflict);
                }
                return Ok(review.receipt);
            }
            Err(Error::NotFound) => {}
            Err(error) => return Err(error),
        }
        let session = self.inventory_session(account_id).await?;
        let result = self
            .observe_inventory(&session, InventoryAction::Review { key }, &route)
            .await?;
        let InventoryResult::Review(terms) = result else {
            return Err(Error::Schema);
        };
        let terms = terms.ok_or(Error::NotFound)?;
        let digest = wire::digest(&(
            "account_cancellation_v1",
            id,
            &session.access,
            &route,
            &terms,
        ))?
        .to_hex();
        self.store
            .save_billing_review(BillingReview {
                access: session.access,
                route,
                confirm: None,
                receipt: CancellationReceipt {
                    preview_id: id,
                    account_id,
                    digest,
                    terms,
                    confirmed_at_ms: None,
                    state: CancellationState::Reviewed,
                    verified: None,
                },
            })
            .await
    }

    async fn confirm_cancellation(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        preview_id: Uuid,
        digest: &str,
        reason: Option<String>,
    ) -> Result<CancellationReceipt> {
        let review = self.store.billing_review(preview_id).await?;
        if review.receipt.digest != digest
            || !review.receipt.terms.accepts_reason(reason.as_deref())
        {
            return Err(Error::Conflict);
        }
        if review.receipt.state != CancellationState::Reviewed {
            if let Some((original, saved)) = review.confirm
                && original == id
                && saved != fingerprint
            {
                return Err(Error::Conflict);
            }
            let route = review.route.clone();
            return Box::pin(self.verify_cancellation(review, &route)).await;
        }
        let session = self.billing_session(&review).await?;
        if review.access != session.access {
            return Err(Error::Conflict);
        }
        let route = review.route.clone();
        let (attempt, context, permit) = self.prepare_inventory(&session, &route).await?;
        let result = async {
            self.verify_session(&session, &permit).await?;
            let (review, send) = self
                .store
                .fence_billing(preview_id, id, fingerprint, digest, reason.as_deref())
                .await?;
            if !send {
                return Ok(review.receipt);
            }
            let invoked = self
                .call(
                    &attempt,
                    &permit,
                    session.client.account_inventory(
                        &attempt,
                        InventoryRequest {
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
                        .update_billing(
                            preview_id,
                            &session.access,
                            BillingUpdate::ChangedBeforeSend,
                        )
                        .await
                }
                Ok(_) => Ok(review.receipt),
                Err(error) => {
                    let _ = Failure::record(error, "account_cancellation_observation");
                    Ok(review.receipt)
                }
            }
        }
        .await;
        Error::combine(result, permit.release().await.map_err(Error::from))
    }

    async fn verify_cancellation(
        &self,
        review: BillingReview,
        route: &RouteChoice,
    ) -> Result<CancellationReceipt> {
        if review.receipt.state != CancellationState::PendingVerification {
            return Ok(review.receipt);
        }
        let session = self.billing_session(&review).await?;
        if session.access.provider != review.access.provider
            || session.access.remote_account != review.access.remote_account
        {
            return Err(Error::Conflict);
        }
        let result = self
            .observe_inventory(
                &session,
                InventoryAction::Verify {
                    key: review.receipt.terms.membership.key.clone(),
                },
                route,
            )
            .await?;
        let InventoryResult::Verify(result) = result else {
            return Err(Error::Schema);
        };
        Box::pin(self.store.update_billing(
            review.receipt.preview_id,
            &session.access,
            BillingUpdate::Verified(result),
        ))
        .await
    }
}
