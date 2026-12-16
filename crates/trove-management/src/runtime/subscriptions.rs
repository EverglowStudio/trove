use super::*;
use crate::store::subscriptions::{
    has_pending_preview, page_limit, runtime_wire, state_in, validate_key,
};
use serde::de::DeserializeOwned;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::catalog::{
    SubscriptionConfig, SubscriptionDraft, SubscriptionItem, subscription_cas_revision,
    subscription_revision_counter,
};
use weft_route::RouteStore;

fn payload<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > 16 * 1024 {
        return Err(Error::Capacity);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Invalid("invalid catalog subscription JSON"))
}
pub(super) fn catalog_error(error: weft_core::ConnectError) -> Error {
    Error::Catalog(Arc::new(error))
}
fn entry(
    workspace: &str,
    item: SubscriptionItem,
    state: Option<SubscriptionRuntimeState>,
) -> Result<SubscriptionEntry> {
    Ok(SubscriptionEntry {
        key: Some(SubscriptionKey {
            workspace_id: workspace.into(),
            item_id: item.item_id,
            ..Default::default()
        })
        .into(),
        draft_json: serde_json::to_vec(&item.subscription).map_err(|_| Error::Schema)?,
        runtime: state.into(),
        revision: item.revision,
        ..Default::default()
    })
}

fn evaluate_provider_route(
    provider_id: &str,
    configured: Option<&RouteChoice>,
    catalog: &weft_route::RouteCatalog,
    runtime_status: Option<&weft_route::RouteStatus>,
) -> (bool, bool, Option<String>) {
    if provider_id == "weft.local-import" {
        return (true, true, None);
    }
    let Some(status) = runtime_status else {
        return (
            configured.is_some(),
            false,
            Some("route_runtime_unavailable".into()),
        );
    };
    if status.closed {
        return (
            configured.is_some(),
            false,
            Some("route_runtime_closed".into()),
        );
    }
    if status.failure.is_some() {
        return (
            configured.is_some(),
            false,
            Some("route_runtime_failed".into()),
        );
    }
    let Some(choice) = configured else {
        return (false, false, Some("provider_route_not_configured".into()));
    };
    match choice.selection.as_ref() {
        Some(route_choice::Selection::Direct(true)) => {
            if catalog.direct_enabled {
                (true, true, None)
            } else {
                (true, false, Some("direct_route_disabled".into()))
            }
        }
        Some(route_choice::Selection::Node(id)) => {
            if catalog
                .nodes
                .iter()
                .any(|node| node.id == *id && node.enabled)
            {
                (true, true, None)
            } else {
                (true, false, Some("route_node_unavailable".into()))
            }
        }
        Some(route_choice::Selection::Pool(id)) => {
            let ready = catalog
                .pools
                .iter()
                .find(|pool| pool.id == *id)
                .is_some_and(|pool| {
                    pool.node_ids.iter().any(|node_id| {
                        catalog
                            .nodes
                            .iter()
                            .any(|node| node.id == *node_id && node.enabled)
                    })
                });
            if ready {
                (true, true, None)
            } else {
                (true, false, Some("route_pool_unavailable".into()))
            }
        }
        _ => (true, false, Some("provider_route_invalid".into())),
    }
}

impl Management {
    pub fn wake_subscription_scheduler(&self) {
        self.store.schedule_changed.notify_one();
    }

    async fn plugin_metadata(&self, provider_id: &str) -> Option<ProviderManifestMetadata> {
        self.plugins
            .lock()
            .await
            .current
            .get(provider_id)
            .map(|plugin| plugin.metadata.clone())
    }

    async fn subscription_entry(
        &self,
        workspace: &str,
        item: SubscriptionItem,
    ) -> Result<SubscriptionEntry> {
        let state = self
            .store
            .observe_subscription(workspace, &item, self.store.now_ms())
            .await?;
        entry(workspace, item, Some(runtime_wire(&state)?))
    }

    async fn subscription_receipt(
        &self,
        library: &trove_core::library::Library,
        receipt: SubscriptionItem,
    ) -> Result<SubscriptionEntry> {
        let current = library
            .catalog()
            .subscription(receipt.item_id.clone())
            .await
            .map_err(catalog_error)?;
        let workspace = library.space().workspace_id;
        let state = self
            .store
            .observe_subscription(&workspace, &current, self.store.now_ms())
            .await?;
        entry(&workspace, receipt, Some(runtime_wire(&state)?))
    }

    pub async fn ensure_subscription(
        &self,
        r: EnsureSubscriptionRequest,
    ) -> Result<SubscriptionEntry> {
        let _work = self.admit_work()?;
        store::uuid(&r.command_id)?;
        let requested: SubscriptionDraft = payload(&r.draft_json)?;
        requested.validate().map_err(catalog_error)?;
        let library = self.store.library(&r.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        library
            .catalog()
            .initialize()
            .await
            .map_err(catalog_error)?;
        // Check idempotent replay against the raw caller payload BEFORE consulting
        // dynamic plugin manifest defaults so replay succeeds regardless of plugin
        // registration changes.
        if let Some(receipt) = library
            .catalog()
            .subscription_ensure_receipt(&r.command_id, &requested)
            .await
            .map_err(catalog_error)?
        {
            return self.subscription_receipt(&library, receipt).await;
        }
        let mut resolved = requested.clone();
        let metadata = self.plugin_metadata(&resolved.source_provider).await;
        if resolved.config.initial_window.is_some()
            || resolved.config.filters.video_quality.is_some()
        {
            let Some(metadata) = metadata.as_ref() else {
                return Err(Error::Invalid(
                    "provider plugin does not declare support for requested subscription options",
                ));
            };
            metadata
                .validate_subscription_config(
                    resolved.kind,
                    &resolved.external_id.value,
                    &resolved.config,
                )
                .map_err(catalog_error)?;
        }
        if resolved.config.initial_window.is_none()
            && let Some(default_window) = metadata
                .as_ref()
                .and_then(|meta| {
                    meta.subscription_capabilities(resolved.kind, &resolved.external_id.value)
                })
                .and_then(|caps| caps.effective_default_initial_window())
        {
            resolved.config.initial_window = Some(default_window);
        }
        let item = library
            .catalog()
            .ensure_subscription_with_defaults(r.command_id, &requested, resolved)
            .await
            .map_err(catalog_error)?;
        let entry = self.subscription_receipt(&library, item).await?;
        self.wake_subscription_scheduler();
        Ok(entry)
    }

    pub async fn update_subscription(
        &self,
        r: UpdateSubscriptionRequest,
    ) -> Result<SubscriptionEntry> {
        let _work = self.admit_work()?;
        store::uuid(&r.command_id)?;
        let key = r
            .key
            .into_option()
            .ok_or(Error::Invalid("subscription key required"))?;
        validate_key(&key)?;
        let requested_config: SubscriptionConfig = payload(&r.config_json)?;
        requested_config.validate().map_err(catalog_error)?;
        let library = self.store.library(&key.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        if let Some(receipt) = library
            .catalog()
            .subscription_update_receipt(
                &r.command_id,
                &key.item_id,
                r.expected_revision,
                &requested_config,
            )
            .await
            .map_err(catalog_error)?
        {
            self.store
                .confirm_filter_rebind(
                    &key,
                    &receipt.subscription.source_provider,
                    &r.command_id,
                    receipt.revision,
                )
                .await?;
            let replay_meta = self
                .plugin_metadata(&receipt.subscription.source_provider)
                .await;
            let replay_caps = replay_meta.as_ref().and_then(|meta| {
                meta.subscription_capabilities(
                    receipt.subscription.kind,
                    &receipt.subscription.external_id.value,
                )
            });
            let replay_effective_window = receipt
                .subscription
                .config
                .initial_window
                .clone()
                .or_else(|| replay_caps.and_then(|caps| caps.effective_default_initial_window()));
            if receipt.subscription.config.initial_window.is_some() || replay_caps.is_some() {
                self.store
                    .reconcile_initial_window(
                        &key,
                        &receipt.subscription.source_provider,
                        replay_effective_window.as_ref(),
                    )
                    .await?;
            }
            return self.subscription_receipt(&library, receipt).await;
        }
        let current = library
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .map_err(catalog_error)?;
        if current.revision != r.expected_revision {
            return Err(Error::Conflict);
        }
        let state = self
            .store
            .observe_subscription(&key.workspace_id, &current, self.store.now_ms())
            .await?;
        let ext = self
            .store
            .reconcile_filter_rebind(&key.workspace_id, &current)
            .await?;
        let previous = &current.subscription.config;
        let metadata = self
            .plugin_metadata(&current.subscription.source_provider)
            .await;
        let target_caps = metadata.as_ref().and_then(|meta| {
            meta.subscription_capabilities(
                current.subscription.kind,
                &current.subscription.external_id.value,
            )
        });
        let window_changed = requested_config.initial_window != previous.initial_window;
        let quality_changed =
            requested_config.filters.video_quality != previous.filters.video_quality;
        if let Some(window) = &requested_config.initial_window
            && (window_changed || metadata.is_some())
            && !target_caps.is_some_and(|caps| caps.supports_initial_window(window))
        {
            return Err(Error::Invalid(
                "provider target does not support requested initial_window",
            ));
        }
        if let Some(quality) = requested_config.filters.video_quality
            && (quality_changed || metadata.is_some())
            && !target_caps.is_some_and(|caps| caps.supports_video_quality(quality))
        {
            return Err(Error::Invalid(
                "provider target does not support requested video_quality",
            ));
        }
        if ext
            .as_ref()
            .and_then(|ext| ext.pending_filter_rebind.as_ref())
            .is_some_and(|pending| pending.command_id != r.command_id)
        {
            return Err(Error::Conflict);
        }
        let filters_changed =
            previous.filters.normalized() != requested_config.filters.normalized();
        // Preserve the committed selector representation on normalized no-op filter
        // reorderings/duplicates so checkpoint digests remain identical.
        let mut effective_config = requested_config.clone();
        if !filters_changed {
            effective_config.filters = if !state.checkpoint_bytes.is_empty() {
                ext.as_ref()
                    .and_then(|ext| ext.committed_filters.clone())
                    .unwrap_or_else(|| previous.filters.clone())
            } else {
                previous.filters.clone()
            };
        }
        let needs_filter_rebind = filters_changed && !state.checkpoint_bytes.is_empty();
        if filters_changed {
            // Only the authoritative workspace publisher owns runtime drain/checkpoint state.
            if self.scheduled_workspace().as_deref() != Some(key.workspace_id.as_str()) {
                return Err(Error::Conflict);
            }
            if needs_filter_rebind {
                if !target_caps.is_some_and(|caps| caps.filter_rebind) {
                    return Err(Error::Invalid(
                        "provider target does not support filter rebind",
                    ));
                }
                if previous.account_ref != effective_config.account_ref
                    || previous.parent_item_id != effective_config.parent_item_id
                    || previous.execution_node_id != effective_config.execution_node_id
                    || !previous
                        .filters
                        .same_non_tag_criteria(&effective_config.filters)
                {
                    return Err(Error::Invalid(
                        "filter rebind only supports same-account, same-target tag filter edits",
                    ));
                }
                let next_counter = subscription_revision_counter(r.expected_revision)
                    .checked_add(1)
                    .ok_or(Error::Capacity)?;
                let target_revision = subscription_cas_revision(next_counter, &effective_config)
                    .map_err(catalog_error)?;
                self.store
                    .prepare_filter_rebind(
                        &key,
                        &current.subscription.source_provider,
                        &r.command_id,
                        target_revision,
                        &previous.filters,
                        &effective_config.filters,
                    )
                    .await?;
            } else {
                self.store
                    .ensure_initial_filters_drained(&key, &current.subscription.source_provider)
                    .await?;
            }
        }
        let allow_reassignment = previous.execution_node_id != effective_config.execution_node_id
            && !previous.enabled
            && !effective_config.enabled
            && state.active_command_id.is_none()
            && self.scheduled_workspace().as_deref() == Some(key.workspace_id.as_str())
            && !has_pending_preview(&state)?;
        let item = match library
            .catalog()
            .update_subscription_with_intent(
                r.command_id.clone(),
                key.item_id.clone(),
                r.expected_revision,
                &requested_config,
                effective_config,
                allow_reassignment,
            )
            .await
        {
            Ok(item) => item,
            Err(error) => {
                if needs_filter_rebind {
                    let _ = self
                        .store
                        .abort_filter_rebind(
                            &key,
                            &current.subscription.source_provider,
                            &r.command_id,
                        )
                        .await;
                }
                return Err(catalog_error(error));
            }
        };
        if needs_filter_rebind {
            self.store
                .confirm_filter_rebind(
                    &key,
                    &current.subscription.source_provider,
                    &r.command_id,
                    item.revision,
                )
                .await?;
        } else if state.checkpoint_bytes.is_empty() {
            let effective_window =
                item.subscription.config.initial_window.clone().or_else(|| {
                    target_caps.and_then(|caps| caps.effective_default_initial_window())
                });
            if item.subscription.config.initial_window.is_some()
                || target_caps.is_some()
                || window_changed
            {
                self.store
                    .reconcile_initial_window(
                        &key,
                        &current.subscription.source_provider,
                        effective_window.as_ref(),
                    )
                    .await?;
            }
        }
        let entry = self.subscription_receipt(&library, item).await?;
        self.wake_subscription_scheduler();
        Ok(entry)
    }

    pub async fn set_subscription_enabled(
        &self,
        r: SetSubscriptionEnabledRequest,
    ) -> Result<SubscriptionEntry> {
        let _work = if r.enabled {
            self.admit_work()?
        } else {
            self.continue_work()?
        };
        let key = r
            .key
            .into_option()
            .ok_or(Error::Invalid("subscription key required"))?;
        validate_key(&key)?;
        let library = self.store.library(&key.workspace_id)?;
        let (entry, reclaim_abandoned, should_wake) = {
            let _gate = self.store.subscription_gate.lock().await;
            let prepared = self
                .store
                .prepare_subscription_enabled_command(
                    &r.command_id,
                    &key,
                    r.enabled,
                    r.clear_credential_pause,
                )
                .await?;
            // Keep the pending intent across an interrupted or uncertain Catalog write.
            let item = library
                .catalog()
                .set_subscription_enabled(r.command_id, key.item_id.clone(), r.enabled)
                .await
                .map_err(catalog_error)?;
            let reclaim = if prepared.applied {
                None
            } else {
                self.store
                    .complete_subscription_enabled_command(&key, &prepared)
                    .await?
            };
            let entry = self.subscription_receipt(&library, item).await?;
            (entry, reclaim, !prepared.applied)
        };
        if let Some(command_id) = reclaim_abandoned {
            self.reclaim_settled_subscription_stages(&command_id).await;
            self.admission
                .lock()
                .expect("management admission")
                .executions
                .remove(&command_id);
        }
        if should_wake {
            self.wake_subscription_scheduler();
        }
        Ok(entry)
    }

    pub async fn run_subscription_now(
        &self,
        request: RunSubscriptionNowRequest,
    ) -> Result<RunSubscriptionNowReceipt> {
        let _work = if request.query || request.cancel {
            self.continue_work()?
        } else {
            self.admit_work()?
        };
        store::known_fields(&request)?;
        store::uuid(&request.command_id)?;
        let key = request
            .key
            .as_option()
            .ok_or(Error::Invalid("subscription key required"))?;
        store::known_fields(key)?;
        validate_key(key)?;
        if request.expected_revision == 0 {
            return Err(Error::Invalid("subscription revision required"));
        }
        if [request.query, request.cancel, request.defer]
            .into_iter()
            .filter(|v| *v)
            .count()
            > 1
        {
            return Err(Error::Invalid("conflicting manual check options"));
        }
        let _gate = self.store.subscription_gate.lock().await;
        if self.scheduled_workspace().as_deref() != Some(&key.workspace_id) {
            return Err(Error::Conflict);
        }
        if request.query || request.cancel {
            return self.store.manual_check(&request, None, None, false).await;
        }
        if let Some(receipt) = self.store.existing_manual(&request).await? {
            return Ok(receipt);
        }
        let receipt = self.try_manual_check(&request, false).await?;
        if receipt.pending || receipt.status == "accepted" {
            self.wake_subscription_scheduler();
        }
        Ok(receipt)
    }

    pub(super) async fn manual_route_ready(
        &self,
        provider: &str,
        route: Option<&RouteChoice>,
    ) -> Result<bool> {
        let status = self
            .routes
            .as_ref()
            .map(|runtime| runtime.status().borrow().clone());
        let catalog = self
            .platform
            .route_catalog()
            .await
            .map_err(weft_route::RouteError::from)?;
        Ok(evaluate_provider_route(provider, route, &catalog.active, status.as_ref()).1)
    }

    // Both callers hold subscription_gate and a live admission token. Never
    // recover with frozen plugin metadata or the previous credential selection.
    pub(super) async fn try_manual_check(
        &self,
        request: &RunSubscriptionNowRequest,
        retry: bool,
    ) -> Result<RunSubscriptionNowReceipt> {
        use crate::store::subscriptions::manual::ManualProvider;
        let key = &*request.key;
        let item = match self
            .store
            .library(&key.workspace_id)?
            .catalog()
            .subscription(key.item_id.clone())
            .await
        {
            Ok(item) => item,
            Err(err) if err.code == connectrpc::ErrorCode::NotFound => {
                return self.store.manual_check(request, None, None, retry).await;
            }
            Err(err) => return Err(catalog_error(err)),
        };
        let provider = &item.subscription.source_provider;
        let plugin = self.plugins.lock().await.current.get(provider).cloned();
        let caps = plugin.as_ref().and_then(|plugin| {
            plugin.metadata.subscription_capabilities(
                item.subscription.kind,
                &item.subscription.external_id.value,
            )
        });
        let scan = if caps.is_some_and(|c| c.retry_scan)
            && item.subscription.config.enabled
            && item.revision == request.expected_revision
        {
            let state = state_in(&self.store.connection, key).await?;
            if state.active_command_id.is_none() && state.paused_reason.is_none() {
                self.verified_retry_scan(&item, &state).await?
            } else {
                None
            }
        } else {
            None
        };
        let config = &item.subscription.config;
        let route_ready = if config.execution_node_id == self.store.node_id
            && config.route_policy != trove_core::library::catalog::SubscriptionRoute::Local
        {
            let route = self
                .store
                .subscription_route_in(&self.store.connection, &key.workspace_id, &item)
                .await?;
            self.manual_route_ready(provider, route.as_ref()).await?
        } else {
            true
        };
        let provider_info = plugin.as_ref().map(|plugin| ManualProvider {
            artifact: &plugin.handle.manifest().artifact,
            view: plugin.metadata.view.as_ref(),
            caps,
            scan: scan.as_ref(),
            route_ready,
        });
        let receipt = self
            .store
            .manual_check(request, Some(&item), provider_info, retry)
            .await?;
        if receipt.status == "accepted" && !receipt.duplicate {
            tracing::info!(target: "trove::management", event="subscription.admit", subscription_id=%key.item_id,
                provider_id=%provider, job_id=%receipt.run_command_id, command_id=%request.command_id,
                phase=TaskPhase::Queued as i32, "manual subscription check admitted");
        }
        Ok(receipt)
    }

    pub async fn get_subscription(&self, key: SubscriptionKey) -> Result<SubscriptionEntry> {
        validate_key(&key)?;
        let library = self.store.library(&key.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        let item = library
            .catalog()
            .subscription(key.item_id)
            .await
            .map_err(catalog_error)?;
        self.subscription_entry(&key.workspace_id, item).await
    }

    pub async fn list_subscriptions(
        &self,
        r: ListSubscriptionsRequest,
    ) -> Result<SubscriptionEntries> {
        let limit = page_limit(r.limit)?;
        let library = self.store.library(&r.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        let page = library
            .catalog()
            .subscription_page(r.after, limit)
            .await
            .map_err(catalog_error)?;
        let mut entries = Vec::with_capacity(page.entries.len());
        for item in page.entries {
            entries.push(self.subscription_entry(&r.workspace_id, item).await?);
        }
        if r.include_summary && !entries.is_empty() {
            self.store
                .populate_subscription_summaries(&r.workspace_id, &mut entries)
                .await?;
        }
        Ok(SubscriptionEntries {
            entries,
            next: if page.has_more {
                page.through
            } else {
                String::new()
            },
            ..Default::default()
        })
    }

    pub async fn subscription_capabilities(
        &self,
        r: SubscriptionCapabilitiesRequest,
    ) -> Result<SubscriptionCapabilities> {
        store::known_fields(&r)?;
        if !r.workspace_id.is_empty() {
            store::text(&r.workspace_id, 256)?;
        }
        if !r.provider_id.is_empty() {
            store::text(&r.provider_id, 128)?;
        }
        let scheduled_workspace_id = self.scheduled_workspace();
        let scheduler_running = scheduled_workspace_id.is_some();
        let effective_workspace = if !r.workspace_id.is_empty() {
            Some(r.workspace_id.as_str())
        } else {
            scheduled_workspace_id.as_deref()
        };
        let workspace_scheduled = scheduler_running
            && effective_workspace.is_some()
            && scheduled_workspace_id.as_deref() == effective_workspace;
        let provider_filter = (!r.provider_id.is_empty()).then_some(r.provider_id.as_str());

        let catalog = self
            .platform
            .route_catalog()
            .await
            .map_err(weft_route::RouteError::from)?;
        let runtime_status = self
            .routes
            .as_ref()
            .map(|runtime| runtime.status().borrow().clone());
        let routes_digest = RouteDigest {
            generation: catalog.generation,
            direct_enabled: catalog.active.direct_enabled,
            enabled_nodes: catalog.active.nodes.iter().filter(|n| n.enabled).count() as u64,
            total_nodes: catalog.active.nodes.len() as u64,
            active_leases: runtime_status
                .as_ref()
                .map_or(0, |s| s.active_leases as u64),
            queued_leases: runtime_status
                .as_ref()
                .map_or(0, |s| s.queued_leases as u64),
            closed: runtime_status.as_ref().is_none_or(|s| s.closed),
            failed: runtime_status.as_ref().is_some_and(|s| s.failure.is_some()),
            ..Default::default()
        };

        let plugins_snapshot: BTreeMap<String, (String, Vec<u8>)> = {
            let plugins = self.plugins.lock().await;
            plugins
                .current
                .iter()
                .filter(|(id, _)| provider_filter.is_none_or(|expected| id.as_str() == expected))
                .map(|(id, registered)| {
                    let manifest = registered.handle.manifest();
                    (
                        id.clone(),
                        (manifest.artifact.clone(), manifest.metadata.clone()),
                    )
                })
                .collect()
        };
        let (all_accounts, provider_routes) = self
            .store
            .scheduling_accounts_and_routes(effective_workspace, provider_filter)
            .await?;

        let mut accounts_by_provider: BTreeMap<String, Vec<SchedulingAccountStatus>> =
            BTreeMap::new();
        for account in all_accounts {
            accounts_by_provider
                .entry(account.provider.clone())
                .or_default()
                .push(account);
        }

        let mut provider_ids = BTreeSet::new();
        if let Some(provider) = provider_filter {
            provider_ids.insert(provider.to_owned());
        } else {
            provider_ids.extend(plugins_snapshot.keys().cloned());
            provider_ids.extend(accounts_by_provider.keys().cloned());
            provider_ids.extend(provider_routes.keys().cloned());
        }

        let mut providers = Vec::with_capacity(provider_ids.len());
        for provider_id in provider_ids {
            let (plugin_registered, artifact, manifest_metadata) =
                match plugins_snapshot.get(&provider_id) {
                    Some((artifact, metadata)) => (true, artifact.clone(), metadata.clone()),
                    None => (false, String::new(), Vec::new()),
                };
            let configured = provider_routes
                .get(&provider_id)
                .and_then(|value| value.as_ref());
            let (provider_route_configured, route_ready, route_unavailable_reason) =
                evaluate_provider_route(
                    &provider_id,
                    configured,
                    &catalog.active,
                    runtime_status.as_ref(),
                );
            let accounts = accounts_by_provider
                .remove(&provider_id)
                .unwrap_or_default();
            let ready_account_count = accounts
                .iter()
                .filter(|account| account.enabled && account.credential_ready)
                .count() as u32;
            let can_schedule =
                workspace_scheduled && plugin_registered && route_ready && ready_account_count > 0;
            providers.push(ProviderSchedulingCapability {
                provider_id,
                plugin_registered,
                artifact,
                manifest_metadata,
                provider_route_configured,
                route_ready,
                route_unavailable_reason,
                accounts,
                ready_account_count,
                can_schedule,
                ..Default::default()
            });
        }

        Ok(SubscriptionCapabilities {
            node_id: self.store.node_id.clone(),
            scheduler_running,
            scheduled_workspace_id,
            routes: Some(routes_digest).into(),
            providers,
            ..Default::default()
        })
    }

    pub async fn put_subscription_backfill(
        &self,
        r: PutSubscriptionBackfillRequest,
    ) -> Result<SubscriptionEntry> {
        let _work = self.admit_work()?;
        let key = r
            .key
            .as_option()
            .ok_or(Error::Invalid("subscription key required"))?
            .clone();
        validate_key(&key)?;
        let _gate = self.store.subscription_gate.lock().await;
        let item = self
            .store
            .library(&key.workspace_id)?
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .map_err(catalog_error)?;
        if r.dry_run
            && !r.archive
            && item.subscription.config.execution_node_id != self.store.node_id
        {
            return Err(Error::Invalid(
                "discovery preview requires the publishing node",
            ));
        }
        let now = self.store.now_ms();
        self.store
            .observe_subscription(&key.workspace_id, &item, now)
            .await?;
        self.store.put_backfill(&key, r, now).await?;
        self.wake_subscription_scheduler();
        entry(
            &key.workspace_id,
            item,
            Some(runtime_wire(
                &state_in(&self.store.connection, &key).await?,
            )?),
        )
    }

    pub async fn seed_subscription_runtime(
        &self,
        r: SeedSubscriptionRuntimeRequest,
    ) -> Result<SubscriptionEntry> {
        let _work = self.admit_work()?;
        let key = r
            .key
            .as_option()
            .ok_or(Error::Invalid("subscription key required"))?
            .clone();
        validate_key(&key)?;
        let _gate = self.store.subscription_gate.lock().await;
        let item = self
            .store
            .library(&key.workspace_id)?
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .map_err(catalog_error)?;
        if item.subscription.config.enabled {
            return Err(Error::Conflict);
        }
        self.store
            .observe_subscription(&key.workspace_id, &item, self.store.now_ms())
            .await?;
        self.store
            .seed_subscription(&key, &item.subscription.config.filters, r)
            .await?;
        entry(
            &key.workspace_id,
            item,
            Some(runtime_wire(
                &state_in(&self.store.connection, &key).await?,
            )?),
        )
    }

    pub async fn list_subscription_runs(
        &self,
        r: SubscriptionHistoryRequest,
    ) -> Result<SubscriptionHistory> {
        let key = r
            .key
            .as_option()
            .ok_or(Error::Invalid("subscription key required"))?;
        self.store
            .subscription_history(key, &r.after, r.limit, r.newest_first)
            .await
    }
}
