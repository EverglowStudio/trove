//! Production Native Messaging Bridge controller wiring `TroveHost` (local `Management`
//! and paired remote `ManagementServiceClient`s) to `trove_browser_helper::native::Client`
//! (`run_bridge_session` = atomic `publish_bridge_state` + `serve_bridge_requests`).

mod admission;
mod live_jobs;

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use tokio::{sync::watch, task::JoinSet};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::unix_ms;
use trove_browser_helper::native::{
    self, BridgeAction, BridgeErrorCode, BridgeJobAction, BridgeJobState, BridgeJobStatus,
    BridgeNode, BridgeNodeKind, BridgePluginCapability, BridgeReadyAccount, BridgeRequestFrame,
    BridgeResponseFrame, BridgeResponseKind, BridgeResult, BridgeStateSnapshot,
    BridgeSubscriptionEntry, CatalogDedupResult, ExternalOperationAction, ExternalOperationResult,
    ExternalOperationState, ExternalQuoteField, ExternalQuoteSummary, InitialWindow,
    SubscriptionState, TagMatchMode, evaluate_subscription_eligibility,
};
use trove_core::library::catalog::{
    ExternalId, IncludeTagMode, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters,
    SubscriptionInitialWindow, SubscriptionKind, SubscriptionRoute, SubscriptionVideoQuality,
};
use trove_management::{
    Management,
    api::{
        self, AccountKey, CapturedFileInput, Empty, EnsureSubscriptionRequest, ExternalCallOptions,
        ExternalCancel, ExternalConfirm, ExternalConsent, ExternalDispatch, ExternalDispatchReason,
        ExternalId as ManagementExternalId, ExternalInspect, ExternalMaterialOrigin,
        ExternalOperationRef, ExternalPage, ExternalPublish, ExternalQuote, ExternalReceipt,
        ExternalSelect, ExternalSelectedMaterial, ExternalState, IntegrationBinding,
        IntegrationCapability, IntegrationDigest, IntegrationExecution, IntegrationFormat,
        IntegrationMaterial, IntegrationProvider, IntegrationRecordRef, IntegrationReference,
        IntegrationStatePart, Job, JobKey, JobPage, ListSubscriptionsRequest,
        ManagementServiceClient, MappingPage, Mutation, Page, Plugin, ProviderSchedulingCapability,
        Record, RemoteKey, RouteChoice, RouteList, SessionInspect, SetSubscriptionEnabledRequest,
        Source, Start, Submit, SubscriptionCapabilities, SubscriptionCapabilitiesRequest,
        SubscriptionKey, UpdateSubscriptionRequest, external_inspection, job, record, route_choice,
    },
    external::{
        CancelOperation, ConfirmOperation, DispatchOperation, InspectOperation, OperationPage,
        OperationReceipt, PublishOperation, QuoteOperation, SelectOperation,
    },
    session::{InspectSession, SessionReceipt},
};
use weft_core::transport::Transport;

use super::{Destination, dispatch};
use crate::{Completion, Error, Result, TroveHost};

const STATE_POLL_INTERVAL: Duration = Duration::from_secs(2);
const DEFAULT_DISCOVERY_POLL_INTERVAL: Duration = Duration::from_secs(1);
const MIN_DISCOVERY_POLL_INTERVAL: Duration = Duration::from_millis(10);
const MAX_DISCOVERY_POLL_INTERVAL: Duration = Duration::from_secs(60);
const MAX_CONCURRENT_PROFILES: usize = native::MAX_PROFILES;
const RPC_TIMEOUT: Duration = Duration::from_secs(15);

/// Paired remote node reachable over Connect `ManagementServiceClient`.
#[derive(Clone)]
pub struct RemoteBridgePeer {
    pub node_id: String,
    pub label: String,
    pub workspace_id: String,
    pub parent_item_id: Option<String>,
    pub max_file_bytes: u64,
    pub has_scheduler: bool,
    pub default_route_mode: Option<String>,
    pub rpc: ManagementServiceClient<Transport>,
}

/// Configuration for attaching `TroveHost` to Chrome's Native Messaging bridge.
#[derive(Clone)]
pub struct NativeBridgeConfig {
    pub native_dir: PathBuf,
    pub extension_origin: String,
    /// Optional explicit Chrome profile UUID. `None` auto-discovers and supervises
    /// all active profiles in `native_dir`.
    pub browser_id: Option<String>,
    pub local_label: String,
    pub local_destination: Destination,
    pub remotes: Vec<RemoteBridgePeer>,
    /// Optional profile discovery/reconnection poll interval (defaults to 1s).
    pub poll_interval: Option<Duration>,
}

/// Live owner of the production Native Bridge supervisor (`publish_bridge_state` +
/// `serve_bridge_requests` across one pinned or all auto-discovered Chrome profiles).
/// Cancelling or closing cleanly drains and joins the snapshot poller and all sessions.
pub struct NativeBridge {
    stop: CancellationToken,
    done: Completion,
}

struct RegisteredBridge {
    id: u64,
    stop: CancellationToken,
    done: Completion,
}

#[derive(Default)]
struct NativeBridgeRegistryState {
    closing: bool,
    next_id: u64,
    entries: Vec<RegisteredBridge>,
}

/// Host-owned registry of live `NativeBridge` supervisors so `TroveHost::close`
/// deterministically cancels and drains all bridges even when callers retain
/// `Arc<NativeBridge>`. Finished or explicitly closed bridges unregister themselves.
#[derive(Clone, Default)]
pub(crate) struct NativeBridgeRegistry(Arc<std::sync::Mutex<NativeBridgeRegistryState>>);

impl NativeBridgeRegistry {
    fn register(
        &self,
        build: impl FnOnce(UnregisterGuard) -> (CancellationToken, Completion),
    ) -> Result<(CancellationToken, Completion)> {
        let mut guard = self.0.lock().expect("native bridge registry");
        if guard.closing {
            return Err(Error::Invalid("host closing"));
        }
        let id = guard.next_id;
        guard.next_id = guard.next_id.wrapping_add(1);
        let unregister = UnregisterGuard {
            registry: self.clone(),
            id,
        };
        let (stop, done) = build(unregister);
        guard.entries.push(RegisteredBridge {
            id,
            stop: stop.clone(),
            done: done.clone(),
        });
        Ok((stop, done))
    }

    fn remove(&self, id: u64) {
        let mut guard = self.0.lock().expect("native bridge registry");
        guard.entries.retain(|entry| entry.id != id);
    }

    pub(crate) fn begin_close(&self) {
        let mut guard = self.0.lock().expect("native bridge registry");
        guard.closing = true;
        for entry in &guard.entries {
            entry.stop.cancel();
        }
    }

    pub(crate) fn take_for_close(&self) -> Vec<Completion> {
        let mut guard = self.0.lock().expect("native bridge registry");
        guard.closing = true;
        guard
            .entries
            .drain(..)
            .map(|entry| {
                entry.stop.cancel();
                entry.done
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn active_count(&self) -> usize {
        self.0.lock().expect("native bridge registry").entries.len()
    }
}

struct UnregisterGuard {
    registry: NativeBridgeRegistry,
    id: u64,
}

impl Drop for UnregisterGuard {
    fn drop(&mut self) {
        self.registry.remove(self.id);
    }
}

impl NativeBridge {
    pub fn begin_close(&self) {
        self.stop.cancel();
    }

    pub async fn close(&self) -> Result<()> {
        self.stop.cancel();
        self.done.clone().await
    }
}

impl Drop for NativeBridge {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl TroveHost {
    #[cfg(test)]
    pub(crate) fn active_native_bridge_count(&self) -> usize {
        self.admission
            .lock()
            .expect("Trove host admission")
            .native_bridges
            .active_count()
    }

    /// Attach this Host (local `Management` + any paired remote `ManagementServiceClient`s)
    /// to Chrome's Native Messaging bridge (either pinned to `config.browser_id` or
    /// auto-discovering all active profiles in `config.native_dir`), serving live node state,
    /// job status, capture dispatch, Catalog dedup queries, and remote subscriptions.
    ///
    /// Never fails if `config.native_dir` does not exist yet or currently has no active
    /// profile sockets; the supervisor attaches automatically when sockets appear or recover.
    pub fn enable_native_browser_bridge(
        &self,
        config: NativeBridgeConfig,
    ) -> Result<Arc<NativeBridge>> {
        let client = Arc::new(
            native::Client::new(native::Config {
                directory: config.native_dir.clone(),
                extension_origin: config.extension_origin.clone(),
            })
            .map_err(|_| Error::Invalid("invalid native browser bridge configuration"))?,
        );
        if let Some(ref browser_id) = config.browser_id {
            let parsed = uuid::Uuid::parse_str(browser_id)
                .map_err(|_| Error::Invalid("invalid native browser bridge profile id"))?;
            if parsed.hyphenated().to_string() != *browser_id {
                return Err(Error::Invalid("invalid native browser bridge profile id"));
            }
        }
        validate_bridge_workspace_id(&config.local_destination.workspace_id)?;
        let local_node_id = self.files.owner().identity().to_owned();
        let mut seen_nodes = HashSet::with_capacity(1 + config.remotes.len());
        seen_nodes.insert(local_node_id.clone());
        for remote in &config.remotes {
            validate_bridge_workspace_id(&remote.workspace_id)?;
            if !seen_nodes.insert(remote.node_id.clone()) {
                return Err(Error::Invalid("duplicate native browser bridge node_id"));
            }
        }
        let management = self.management.clone();
        let poll_interval = config
            .poll_interval
            .unwrap_or(DEFAULT_DISCOVERY_POLL_INTERVAL)
            .clamp(MIN_DISCOVERY_POLL_INTERVAL, MAX_DISCOVERY_POLL_INTERVAL);

        let runtime = Arc::new(BridgeRuntime {
            observations: Default::default(),
            local_node_id,
            local_label: config.local_label,
            local_destination: config.local_destination,
            management,
            remotes: config.remotes,
        });
        let pinned_browser_id = config.browser_id;

        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        let (stop, done) = admission.native_bridges.register(|unregister| {
            let stop = CancellationToken::new();
            let task_stop = stop.clone();
            let task = tokio::spawn(async move {
                let _unregister = unregister;
                let (state_tx, initial_rx) = watch::channel(BridgeStateSnapshot::default());
                drop(initial_rx);

                let poll_runtime = runtime.clone();
                let poll_stop = task_stop.child_token();
                let poll_tx = state_tx.clone();
                let poller = tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            biased;
                            _ = poll_stop.cancelled() => return,
                            _ = tokio::time::sleep(STATE_POLL_INTERVAL) => {
                                if poll_tx.receiver_count() == 0 {
                                    continue;
                                }
                                let snap = tokio::select! {
                                    biased;
                                    _ = poll_stop.cancelled() => return,
                                    snap = poll_runtime.collect_snapshot() => snap,
                                };
                                let _ = poll_tx.send_replace(snap);
                            }
                        }
                    }
                });

                let mut sessions: JoinSet<(String, std::result::Result<(), native::Error>)> =
                    JoinSet::new();
                let mut active_sessions: HashMap<String, tokio::task::Id> = HashMap::new();
                let mut ticker = tokio::time::interval(poll_interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

                loop {
                    tokio::select! {
                        biased;
                        _ = task_stop.cancelled() => break,
                        joined = sessions.join_next(), if !sessions.is_empty() => {
                            match joined {
                                Some(Ok((profile_id, result))) => {
                                    active_sessions.remove(&profile_id);
                                    if let Err(error) = result {
                                        tracing::debug!(
                                            target: "trove::host::browser_bridge",
                                            error = %error,
                                            "native browser bridge profile session ended"
                                        );
                                    }
                                }
                                Some(Err(join_error)) => {
                                    let failed_id = join_error.id();
                                    active_sessions.retain(|_, id| *id != failed_id);
                                }
                                None => {}
                            }
                        }
                        _ = ticker.tick() => {
                            let discovered = match client.discover_profiles() {
                                Ok(profiles) => profiles,
                                Err(error) => {
                                    tracing::debug!(
                                        target: "trove::host::browser_bridge",
                                        error = %error,
                                        "native browser bridge profile discovery skipped tick"
                                    );
                                    continue;
                                }
                            };
                            for profile_id in discovered {
                                if let Some(ref pinned) = pinned_browser_id
                                    && pinned != &profile_id
                                {
                                    continue;
                                }
                                if active_sessions.contains_key(&profile_id) {
                                    continue;
                                }
                                if active_sessions.len() >= MAX_CONCURRENT_PROFILES {
                                    break;
                                }
                                let session_client = client.clone();
                                let session_runtime = runtime.clone();
                                let session_tx = state_tx.clone();
                                let session_stop = task_stop.child_token();
                                let spawned_id = profile_id.clone();
                                let handle = sessions.spawn(async move {
                                    let initial = tokio::select! {
                                        biased;
                                        _ = session_stop.cancelled() => return (spawned_id, Ok(())),
                                        snap = session_runtime.collect_snapshot() => snap,
                                    };
                                    let _ = session_tx.send_replace(initial);
                                    let mut state_rx = session_tx.subscribe();
                                    let handle_runtime = session_runtime.clone();
                                    let refresh_tx = session_tx.clone();
                                    let cb_stop = session_stop.clone();
                                    let res = session_client
                                        .run_bridge_session(
                                            &spawned_id,
                                            &mut state_rx,
                                            move |request| {
                                                let rt = handle_runtime.clone();
                                                let tx = refresh_tx.clone();
                                                let stop = cb_stop.clone();
                                                async move { rt.handle_request(request, &tx, &stop).await }
                                            },
                                            &session_stop,
                                        )
                                        .await;
                                    (spawned_id, res)
                                });
                                active_sessions.insert(profile_id, handle.id());
                            }
                        }
                    }
                }

                task_stop.cancel();
                while sessions.join_next().await.is_some() {}
                let _ = poller.await;
                Ok(())
            });
            let done = weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost);
            (stop, done)
        })?;

        Ok(Arc::new(NativeBridge { stop, done }))
    }
}

pub(super) fn validate_bridge_workspace_id(workspace_id: &str) -> Result<&str> {
    if workspace_id.trim().is_empty()
        || workspace_id.trim() != workspace_id
        || workspace_id.len() > 128
        || workspace_id.chars().any(char::is_control)
    {
        return Err(Error::Invalid("invalid native browser bridge workspace_id"));
    }
    Ok(workspace_id)
}

struct BridgeRuntime {
    observations: live_jobs::JobObservations,
    local_node_id: String,
    local_label: String,
    local_destination: Destination,
    management: Arc<Management>,
    remotes: Vec<RemoteBridgePeer>,
}

impl BridgeRuntime {
    pub(super) fn local_workspace_id(&self) -> Option<&str> {
        validate_bridge_workspace_id(&self.local_destination.workspace_id).ok()
    }

    pub(super) fn remote_workspace_id(remote: &RemoteBridgePeer) -> Option<&str> {
        validate_bridge_workspace_id(&remote.workspace_id).ok()
    }

    async fn collect_snapshot(&self) -> BridgeStateSnapshot {
        let mut nodes = Vec::with_capacity(1 + self.remotes.len());
        let mut jobs = Vec::new();

        // Local node projection from real Management state.
        let local_plugins = self.management.plugins().await;
        let local_routes = self.management.routes().await.ok();
        let local_accounts = self.collect_local_accounts().await;
        let (route_modes, default_route_mode) = project_routes(local_routes.as_ref());
        nodes.push(BridgeNode {
            node_id: self.local_node_id.clone(),
            label: self.local_label.clone(),
            kind: BridgeNodeKind::Local,
            online: true,
            has_scheduler: false,
            scheduled_workspace_id: None,
            route_modes,
            default_route_mode,
            plugins: project_plugins(&local_plugins.plugins, false),
            ready_accounts: local_accounts,
        });
        if let Some(local_ws) = self.local_workspace_id() {
            let local_ws = local_ws.to_owned();
            let local_jobs = live_jobs::snapshot_jobs(|mut page| {
                let local_ws = local_ws.clone();
                async move {
                    page.workspace_id = Some(local_ws.clone());
                    self.management
                        .jobs_in_workspace(page, Some(&local_ws))
                        .await
                        .ok()
                }
            })
            .await;
            jobs.extend(
                local_jobs
                    .into_iter()
                    .map(|job| (self.local_node_id.clone(), job)),
            );
        }

        // Paired remote node projections over live ManagementServiceClient RPCs
        // (including W2-S `GetSubscriptionCapabilities` for authoritative scheduling readiness).
        for remote in &self.remotes {
            let polled = self.poll_remote(remote).await;
            let (route_modes, projected_default_route) = project_routes(polled.routes.as_ref());
            let default_route_mode = remote
                .default_route_mode
                .as_ref()
                .filter(|mode| route_modes.contains(mode))
                .cloned()
                .or(projected_default_route);
            let (has_scheduler, scheduled_workspace_id, projected_plugins, projected_accounts) =
                if let Some(caps) = polled.capabilities.as_ref() {
                    let (plugins, accounts) =
                        project_subscription_capabilities(&polled.plugins, caps);
                    (
                        caps.scheduler_running,
                        caps.scheduled_workspace_id.clone(),
                        plugins,
                        accounts,
                    )
                } else {
                    (
                        remote.has_scheduler,
                        remote.has_scheduler.then(|| remote.workspace_id.clone()),
                        project_plugins(&polled.plugins, remote.has_scheduler),
                        polled.accounts,
                    )
                };
            nodes.push(BridgeNode {
                node_id: remote.node_id.clone(),
                label: remote.label.clone(),
                kind: BridgeNodeKind::Remote,
                online: polled.online,
                has_scheduler,
                scheduled_workspace_id,
                route_modes,
                default_route_mode,
                plugins: projected_plugins,
                ready_accounts: projected_accounts,
            });
            for job in polled.jobs {
                jobs.push((remote.node_id.clone(), job));
            }
        }

        // Order by retention priority (`Active`, then `ReservedCapture`, then `History`,
        // newest-first within each tier) BEFORE count truncation and byte-budget trimming so
        // reserved browser captures are never evicted by newer background subscription history.
        jobs.sort_by(|(_, a), (_, b)| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| b.job.command_id.cmp(&a.job.command_id))
        });
        jobs.truncate(native::MAX_BRIDGE_JOBS);
        let mut snapshot = BridgeStateSnapshot {
            host_connected: true,
            nodes,
            preferences: Default::default(),
            jobs: Vec::new(),
        };
        let frame_limit = native::MAX_CONTROL_BYTES.saturating_sub(1024);
        let base_bytes = serde_json::to_vec(&snapshot).map_or(frame_limit, |bytes| bytes.len());
        let jobs_budget = frame_limit.saturating_sub(base_bytes);
        snapshot.jobs = self.project_jobs_with_budget(jobs, jobs_budget).await;
        let mut size = serde_json::to_vec(&snapshot).map_or(usize::MAX, |bytes| bytes.len());
        while size > frame_limit {
            let Some(job) = snapshot.jobs.pop() else {
                break;
            };
            size = size.saturating_sub(serde_json::to_vec(&job).map_or(0, |v| v.len()));
        }
        // Only after all truncation and byte budgeting is complete, sort into presentation order.
        live_jobs::sort_bridge_jobs_for_display(&mut snapshot.jobs);
        snapshot
    }

    async fn collect_local_accounts(&self) -> Vec<BridgeReadyAccount> {
        let Ok(records) = self
            .management
            .store
            .list(Page {
                kind: "account".into(),
                limit: 64,
                ..Default::default()
            })
            .await
        else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for rec in records.records {
            let Some(record::Value::Account(acc)) = rec.value else {
                continue;
            };
            let status = self.management.store.credential_state(&acc.id).await.ok();
            let ready = status.as_ref().is_some_and(|s| s.present);
            let phase = status
                .as_ref()
                .map(|s| format!("{:?}", s.phase).to_lowercase());
            out.push(BridgeReadyAccount {
                account_id: acc.id,
                provider: acc.provider,
                label: acc.label,
                remote_id: acc.remote_id,
                ready,
                enabled: acc.enabled,
                credential_phase: phase,
            });
        }
        out
    }

    async fn poll_remote(&self, remote: &RemoteBridgePeer) -> PolledRemote {
        let plugins_res =
            tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_plugins(Empty::default())).await;
        let Ok(Ok(plugins_msg)) = plugins_res else {
            return PolledRemote::offline();
        };
        let plugins = plugins_msg.into_owned().plugins;
        let routes = tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_routes(Empty::default()))
            .await
            .ok()
            .and_then(|r| r.ok())
            .map(|r| r.into_owned());
        let capabilities = tokio::time::timeout(
            RPC_TIMEOUT,
            remote
                .rpc
                .get_subscription_capabilities(SubscriptionCapabilitiesRequest {
                    workspace_id: remote.workspace_id.clone(),
                    provider_id: String::new(),
                    ..Default::default()
                }),
        )
        .await
        .ok()
        .and_then(|r| r.ok())
        .map(|c| c.into_owned());
        let jobs = if let Some(remote_ws) = Self::remote_workspace_id(remote) {
            let remote_ws = remote_ws.to_owned();
            live_jobs::snapshot_jobs(|mut page| {
                let remote_ws = remote_ws.clone();
                async move {
                    page.workspace_id = Some(remote_ws);
                    tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_jobs(page))
                        .await
                        .ok()?
                        .ok()
                        .map(|reply| reply.into_owned())
                }
            })
            .await
        } else {
            Vec::new()
        };

        // When `GetSubscriptionCapabilities` succeeded, accounts come directly from its
        // authoritative `SchedulingAccountStatus` entries; fall back only if unavailable.
        let mut accounts = Vec::new();
        if capabilities.is_none()
            && let Ok(Ok(records)) = tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.list(Page {
                    kind: "account".into(),
                    limit: 64,
                    ..Default::default()
                }),
            )
            .await
        {
            for rec in records.into_owned().records {
                let Some(record::Value::Account(acc)) = rec.value else {
                    continue;
                };
                let status = tokio::time::timeout(
                    RPC_TIMEOUT,
                    remote.rpc.credential_state(AccountKey {
                        account_id: acc.id.clone(),
                        ..Default::default()
                    }),
                )
                .await
                .ok()
                .and_then(|r| r.ok())
                .map(|r| r.into_owned());
                let ready = status.as_ref().is_some_and(|s| s.present);
                let phase = status
                    .as_ref()
                    .map(|s| format!("{:?}", s.phase).to_lowercase());
                accounts.push(BridgeReadyAccount {
                    account_id: acc.id,
                    provider: acc.provider,
                    label: acc.label,
                    remote_id: acc.remote_id,
                    ready,
                    enabled: acc.enabled,
                    credential_phase: phase,
                });
            }
        }
        PolledRemote {
            online: true,
            plugins,
            routes,
            capabilities,
            accounts,
            jobs,
        }
    }

    async fn handle_request(
        &self,
        request: BridgeRequestFrame,
        updates: &watch::Sender<BridgeStateSnapshot>,
        stop: &CancellationToken,
    ) -> BridgeResponseFrame {
        // A snapshot prompts the popup to read outstanding receipts. Read-only
        // requests must never feed another snapshot back into that cycle.
        let refresh = match &request.action {
            BridgeAction::JobAction { .. }
            | BridgeAction::CreateSubscription { .. }
            | BridgeAction::UpdateSubscription { .. } => true,
            BridgeAction::ExternalOperation { operation, .. } => !matches!(
                operation,
                ExternalOperationAction::Get { .. } | ExternalOperationAction::List { .. }
            ),
            _ => false,
        };
        let result = match request.action {
            BridgeAction::GetJob {
                node_id,
                command_id,
            } => Box::pin(self.get_job(&node_id, &command_id)).await,
            BridgeAction::LoadJobTargets {
                node_id,
                command_id,
                cursor,
                limit,
            } => {
                Box::pin(self.load_job_targets(
                    &request.request_id,
                    &node_id,
                    &command_id,
                    cursor.as_deref(),
                    limit,
                ))
                .await
            }
            BridgeAction::SubmitCapture {
                command_ids,
                target_node_id,
                route_mode,
                capture,
            } => {
                Box::pin(self.handle_submit_capture(
                    &target_node_id,
                    route_mode.as_deref(),
                    *capture,
                    command_ids,
                ))
                .await
            }
            BridgeAction::CheckCatalogDedup {
                target_node_id,
                provider,
                work_external_ids,
                media_external_ids,
            } => {
                Box::pin(self.handle_catalog_dedup(
                    &target_node_id,
                    &provider,
                    work_external_ids,
                    media_external_ids,
                ))
                .await
            }
            BridgeAction::JobAction {
                node_id,
                command_id,
                job_action,
            } => Box::pin(self.handle_job_action(&node_id, &command_id, job_action)).await,
            BridgeAction::QuerySubscription {
                target_node_id,
                provider,
                canonical_creator_id,
            } => {
                Box::pin(self.handle_query_subscription(
                    target_node_id.as_deref(),
                    &provider,
                    &canonical_creator_id,
                ))
                .await
            }
            BridgeAction::CreateSubscription {
                target_node_id,
                provider,
                canonical_creator_id,
                display_name,
                account_id,
                initial_window,
                include_tags,
                include_tag_mode,
                video_quality,
            } => {
                Box::pin(self.handle_create_subscription(
                    &target_node_id,
                    &provider,
                    &canonical_creator_id,
                    display_name.as_deref(),
                    account_id.as_deref(),
                    initial_window,
                    include_tags,
                    include_tag_mode,
                    video_quality,
                ))
                .await
            }
            BridgeAction::UpdateSubscription {
                target_node_id,
                subscription_id,
                expected_revision,
                include_tags,
                include_tag_mode,
                enabled,
                video_quality,
                ..
            } => {
                Box::pin(self.handle_update_subscription(
                    &target_node_id,
                    &subscription_id,
                    &expected_revision,
                    include_tags,
                    include_tag_mode,
                    enabled,
                    video_quality,
                ))
                .await
            }
            BridgeAction::ExternalOperation {
                target_node_id,
                provider,
                operation,
            } => {
                Box::pin(self.handle_external_operation(&target_node_id, &provider, operation))
                    .await
            }
            _ => BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            },
        };
        if refresh {
            tokio::select! {
                biased;
                _ = stop.cancelled() => {}
                snap = Box::pin(self.collect_snapshot()) => { updates.send_replace(snap); }
            }
        }
        BridgeResponseFrame {
            version: 1,
            kind: BridgeResponseKind::BridgeResponse,
            request_id: request.request_id,
            result,
        }
    }

    async fn handle_catalog_dedup(
        &self,
        target_node_id: &str,
        provider: &str,
        work_external_ids: Vec<String>,
        media_external_ids: Vec<String>,
    ) -> BridgeResult {
        let target = if target_node_id == self.local_node_id {
            ExternalTarget::Local
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == target_node_id) {
            ExternalTarget::Remote(remote)
        } else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            };
        };

        let mut work_matches: Vec<(String, String)> = Vec::new();
        let mut media_matches: Vec<(String, String)> = Vec::new();
        for id in &work_external_ids {
            if let Some(src_id) = self.lookup_source_id(target, provider, id).await {
                work_matches.push((id.clone(), src_id));
            }
        }
        for id in &media_external_ids {
            if let Some(src_id) = self.lookup_source_id(target, provider, id).await {
                media_matches.push((id.clone(), src_id));
            }
        }

        let mut published_source_ids = HashSet::new();
        let mut completed_commands_by_source: HashMap<String, Vec<String>> = HashMap::new();
        if !work_matches.is_empty() || !media_matches.is_empty() {
            let matched_sources: HashSet<&str> = work_matches
                .iter()
                .chain(media_matches.iter())
                .map(|(_, src_id)| src_id.as_str())
                .collect();
            self.collect_published_sources_for_dedup(
                target,
                &matched_sources,
                &mut published_source_ids,
                &mut completed_commands_by_source,
            )
            .await;
        }

        let mut existing_work_ids = Vec::new();
        let mut registered_work_ids = Vec::new();
        for (ext_id, src_id) in &work_matches {
            if published_source_ids.contains(src_id) {
                existing_work_ids.push(ext_id.clone());
            } else {
                registered_work_ids.push(ext_id.clone());
            }
        }

        let mut existing_media_set = HashSet::new();
        let mut existing_media_ids = Vec::new();
        let mut registered_media_ids = Vec::new();
        for (ext_id, src_id) in &media_matches {
            if published_source_ids.contains(src_id) {
                if existing_media_set.insert(ext_id.clone()) {
                    existing_media_ids.push(ext_id.clone());
                }
            } else {
                registered_media_ids.push(ext_id.clone());
            }
        }

        // Also check durable published mappings on completed jobs of matched work sources so
        // individual published assets under a work source are verified against Catalog items.
        if !media_external_ids.is_empty() && !completed_commands_by_source.is_empty() {
            let wanted_media: HashSet<&str> =
                media_external_ids.iter().map(String::as_str).collect();
            for cmd_ids in completed_commands_by_source.values() {
                for command_id in cmd_ids.iter().take(8) {
                    let mappings = self.list_mappings_for_dedup(target, command_id).await;
                    for mapping in mappings {
                        if !mapping.item_id.is_empty()
                            && mapping.provider == provider
                            && wanted_media.contains(mapping.remote_id.as_str())
                            && existing_media_set.insert(mapping.remote_id.clone())
                        {
                            existing_media_ids.push(mapping.remote_id);
                        }
                    }
                }
            }
            registered_media_ids.retain(|id| !existing_media_set.contains(id));
        }

        BridgeResult::CatalogDedup {
            dedup: CatalogDedupResult {
                target_node_id: target_node_id.to_owned(),
                provider: provider.to_owned(),
                existing_work_ids,
                existing_media_ids,
                registered_work_ids,
                registered_media_ids,
            },
        }
    }

    async fn lookup_source_id(
        &self,
        target: ExternalTarget<'_>,
        provider: &str,
        remote_id: &str,
    ) -> Option<String> {
        let workspace_id = match target {
            ExternalTarget::Local => self.local_workspace_id()?,
            ExternalTarget::Remote(remote) => Self::remote_workspace_id(remote)?,
        };
        let rec = match target {
            ExternalTarget::Local => self
                .management
                .store
                .lookup_remote(RemoteKey {
                    kind: "source".into(),
                    provider: provider.into(),
                    workspace_id: workspace_id.to_owned(),
                    remote_id: remote_id.into(),
                    ..Default::default()
                })
                .await
                .ok()?,
            ExternalTarget::Remote(remote) => tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.lookup_remote(RemoteKey {
                    kind: "source".into(),
                    provider: provider.into(),
                    workspace_id: workspace_id.to_owned(),
                    remote_id: remote_id.into(),
                    ..Default::default()
                }),
            )
            .await
            .ok()?
            .ok()?
            .into_owned(),
        };
        match rec.value {
            Some(record::Value::Source(src)) if !src.id.is_empty() => Some(src.id),
            _ => None,
        }
    }

    async fn collect_published_sources_for_dedup(
        &self,
        target: ExternalTarget<'_>,
        matched_sources: &HashSet<&str>,
        published_source_ids: &mut HashSet<String>,
        completed_commands_by_source: &mut HashMap<String, Vec<String>>,
    ) {
        const MAX_JOB_PAGES: usize = 32;
        let Some(workspace_id) = (match target {
            ExternalTarget::Local => self.local_workspace_id(),
            ExternalTarget::Remote(remote) => Self::remote_workspace_id(remote),
        }) else {
            return;
        };
        let mut after = String::new();
        for _ in 0..MAX_JOB_PAGES {
            let page = JobPage {
                after: after.clone(),
                limit: 128,
                workspace_id: Some(workspace_id.to_owned()),
                ..Default::default()
            };
            let jobs_resp = match target {
                ExternalTarget::Local => match self.management.jobs(page).await {
                    Ok(resp) => resp,
                    Err(_) => break,
                },
                ExternalTarget::Remote(remote) => {
                    match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_jobs(page)).await {
                        Ok(Ok(resp)) => resp.into_owned(),
                        _ => break,
                    }
                }
            };
            for j in jobs_resp.jobs {
                if !matched_sources.contains(j.source_id.as_str()) {
                    continue;
                }
                let confirmed_published = j.state == "completed"
                    && (j.published_files > 0
                        || matches!(
                            j.compacted_result,
                            Some(job::CompactedResult::Compacted(ref c))
                                if !c.root_item_id.is_empty()
                        ));
                if confirmed_published {
                    published_source_ids.insert(j.source_id.clone());
                    completed_commands_by_source
                        .entry(j.source_id)
                        .or_default()
                        .push(j.command_id);
                }
            }
            if jobs_resp.next.is_empty() || jobs_resp.next == after {
                break;
            }
            after = jobs_resp.next;
        }
    }

    async fn list_mappings_for_dedup(
        &self,
        target: ExternalTarget<'_>,
        command_id: &str,
    ) -> Vec<api::Mapping> {
        const MAX_MAPPING_PAGES: usize = 8;
        let mut out = Vec::new();
        let mut after = String::new();
        for _ in 0..MAX_MAPPING_PAGES {
            let page = MappingPage {
                command_id: command_id.to_owned(),
                after: after.clone(),
                limit: 128,
                ..Default::default()
            };
            let resp = match target {
                ExternalTarget::Local => match self.management.mappings(page).await {
                    Ok(resp) => resp,
                    Err(_) => break,
                },
                ExternalTarget::Remote(remote) => {
                    match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_mappings(page)).await {
                        Ok(Ok(resp)) => resp.into_owned(),
                        _ => break,
                    }
                }
            };
            out.extend(resp.mappings);
            if resp.next.is_empty() || resp.next == after {
                break;
            }
            after = resp.next;
        }
        out
    }

    async fn handle_job_action(
        &self,
        node_id: &str,
        command_id: &str,
        action: BridgeJobAction,
    ) -> BridgeResult {
        if !matches!(
            action,
            BridgeJobAction::Cancel
                | BridgeJobAction::Pause
                | BridgeJobAction::Resume
                | BridgeJobAction::Retry
        ) {
            return BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            };
        }
        if node_id == self.local_node_id {
            let Some(workspace) = self.local_workspace_id() else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            };
            let workspace_opt = Some(workspace);
            let outcome: std::result::Result<Job, BridgeErrorCode> = match action {
                BridgeJobAction::Cancel => self
                    .management
                    .cancel_in_workspace(command_id, workspace_opt)
                    .await
                    .map_err(map_management_failure),
                BridgeJobAction::Pause => self
                    .management
                    .pause_in_workspace(command_id, workspace_opt)
                    .await
                    .map_err(map_management_error),
                BridgeJobAction::Resume => self
                    .management
                    .resume_in_workspace(command_id, workspace_opt)
                    .await
                    .map_err(map_management_error),
                BridgeJobAction::Retry => {
                    let req = api::RetryJobRequest {
                        command_id: command_id.to_owned(),
                        return_on_admission: true,
                        workspace_id: Some(workspace.to_owned()),
                        ..Default::default()
                    };
                    match self.management.retry_job(req).await {
                        Ok((target_command_id, _)) => self
                            .management
                            .job_in_workspace(&target_command_id, workspace_opt)
                            .await
                            .map_err(map_management_error),
                        Err(err) => Err(map_management_error(err)),
                    }
                }
            };
            match outcome {
                Ok(job) => BridgeResult::JobUpdated {
                    job: self.observe_job_bounded(node_id, &job, false).await,
                },
                Err(code) => BridgeResult::Error {
                    code,
                    block_reason: None,
                },
            }
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == node_id) {
            let Some(remote_ws) = Self::remote_workspace_id(remote) else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            };
            let key = JobKey {
                command_id: command_id.to_owned(),
                workspace_id: Some(remote_ws.to_owned()),
                ..Default::default()
            };
            let rpc_result = match action {
                BridgeJobAction::Cancel => {
                    tokio::time::timeout(RPC_TIMEOUT, remote.rpc.cancel_job(key)).await
                }
                BridgeJobAction::Pause => {
                    tokio::time::timeout(RPC_TIMEOUT, remote.rpc.pause_job(key)).await
                }
                BridgeJobAction::Resume => {
                    tokio::time::timeout(RPC_TIMEOUT, remote.rpc.resume_job(key)).await
                }
                BridgeJobAction::Retry => {
                    let req = api::RetryJobRequest {
                        command_id: command_id.to_owned(),
                        return_on_admission: true,
                        workspace_id: Some(remote_ws.to_owned()),
                        ..Default::default()
                    };
                    tokio::time::timeout(RPC_TIMEOUT, remote.rpc.retry_job(req)).await
                }
            };
            match rpc_result {
                Ok(Ok(job)) => BridgeResult::JobUpdated {
                    job: self
                        .observe_job_bounded(node_id, &job.into_owned(), false)
                        .await,
                },
                Ok(Err(e)) if !is_uncertain_connect_error(&e) => BridgeResult::Error {
                    code: map_connect_error(e),
                    block_reason: None,
                },
                _ => BridgeResult::Error {
                    code: BridgeErrorCode::Unconfirmed,
                    block_reason: None,
                },
            }
        } else {
            BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            }
        }
    }

    async fn handle_query_subscription(
        &self,
        target_node_id: Option<&str>,
        provider: &str,
        canonical_creator_id: &str,
    ) -> BridgeResult {
        let snapshot = self.collect_snapshot().await;
        let eligibility =
            evaluate_subscription_eligibility(&snapshot.nodes, target_node_id, provider, None);
        let Some(node_id) = eligibility.target_node_id.as_deref() else {
            return BridgeResult::SubscriptionStatus {
                eligibility,
                subscription: None,
            };
        };
        let Some(remote) = self.remotes.iter().find(|r| r.node_id == node_id) else {
            return BridgeResult::SubscriptionStatus {
                eligibility,
                subscription: None,
            };
        };
        let Ok(Ok(entries)) = tokio::time::timeout(
            RPC_TIMEOUT,
            remote.rpc.list_subscriptions(ListSubscriptionsRequest {
                workspace_id: remote.workspace_id.clone(),
                limit: 128,
                ..Default::default()
            }),
        )
        .await
        else {
            return BridgeResult::SubscriptionStatus {
                eligibility,
                subscription: None,
            };
        };
        let found = entries.into_owned().entries.into_iter().find_map(|entry| {
            match_subscription_entry(node_id, provider, canonical_creator_id, &entry)
        });
        BridgeResult::SubscriptionStatus {
            eligibility,
            subscription: found,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_create_subscription(
        &self,
        target_node_id: &str,
        provider: &str,
        canonical_creator_id: &str,
        display_name: Option<&str>,
        account_id: Option<&str>,
        initial_window: InitialWindow,
        include_tags: Vec<String>,
        include_tag_mode: TagMatchMode,
        video_quality: Option<String>,
    ) -> BridgeResult {
        let Some(remote) = self.remotes.iter().find(|r| r.node_id == target_node_id) else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            };
        };
        let draft = match build_subscription_draft(
            target_node_id,
            provider,
            canonical_creator_id,
            display_name,
            account_id,
            remote.parent_item_id.clone(),
            &initial_window,
            include_tags,
            include_tag_mode,
            video_quality.as_deref(),
        ) {
            Ok(draft) => draft,
            Err(_) => {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            }
        };
        let Ok(draft_json) = serde_json::to_vec(&draft) else {
            return BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            };
        };
        match tokio::time::timeout(
            RPC_TIMEOUT,
            remote.rpc.ensure_subscription(EnsureSubscriptionRequest {
                command_id: uuid::Uuid::now_v7().to_string(),
                workspace_id: remote.workspace_id.clone(),
                draft_json,
                ..Default::default()
            }),
        )
        .await
        {
            Ok(Ok(entry)) => {
                let entry = entry.into_owned();
                if let Some(projected) = project_subscription_entry(target_node_id, &entry) {
                    BridgeResult::SubscriptionUpdated {
                        subscription: projected,
                    }
                } else {
                    BridgeResult::Error {
                        code: BridgeErrorCode::Failed,
                        block_reason: None,
                    }
                }
            }
            Ok(Err(err))
                if matches!(
                    err.code,
                    connectrpc::ErrorCode::FailedPrecondition | connectrpc::ErrorCode::Aborted
                ) =>
            {
                BridgeResult::Error {
                    code: BridgeErrorCode::Conflict,
                    block_reason: None,
                }
            }
            _ => BridgeResult::Error {
                code: BridgeErrorCode::Failed,
                block_reason: None,
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_update_subscription(
        &self,
        target_node_id: &str,
        subscription_id: &str,
        expected_revision: &str,
        include_tags: Vec<String>,
        include_tag_mode: TagMatchMode,
        enabled: Option<bool>,
        video_quality: Option<String>,
    ) -> BridgeResult {
        let Some(remote) = self.remotes.iter().find(|r| r.node_id == target_node_id) else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            };
        };
        let Ok(expected_rev) = expected_revision.parse::<u64>() else {
            return BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            };
        };
        let key = SubscriptionKey {
            workspace_id: remote.workspace_id.clone(),
            item_id: subscription_id.to_owned(),
            ..Default::default()
        };
        // Load existing SubscriptionConfig so non-tag criteria, interval, route_policy,
        // parent_item_id, account_ref, and initial_window are preserved across edits.
        let Ok(Ok(existing_page)) = tokio::time::timeout(
            RPC_TIMEOUT,
            remote.rpc.list_subscriptions(ListSubscriptionsRequest {
                workspace_id: remote.workspace_id.clone(),
                limit: 128,
                ..Default::default()
            }),
        )
        .await
        else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NodeOffline,
                block_reason: None,
            };
        };
        let Some(existing_entry) = existing_page.into_owned().entries.into_iter().find(|e| {
            e.key
                .as_option()
                .is_some_and(|k| k.item_id == subscription_id)
        }) else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            };
        };
        let Ok(existing_draft) =
            serde_json::from_slice::<SubscriptionDraft>(&existing_entry.draft_json)
        else {
            return BridgeResult::Error {
                code: BridgeErrorCode::Failed,
                block_reason: None,
            };
        };
        let mut updated_config = existing_draft.config;
        updated_config.filters.include_tags = include_tags;
        updated_config.filters.include_tag_mode = if updated_config.filters.include_tags.is_empty()
        {
            None
        } else {
            Some(to_core_tag_mode(include_tag_mode))
        };
        if let Some(vq) = video_quality.as_deref() {
            let Ok(parsed_vq) = to_core_video_quality(vq) else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            };
            updated_config.filters.video_quality = Some(parsed_vq);
        }
        if let Some(en) = enabled {
            updated_config.enabled = en;
        }
        let Ok(config_json) = serde_json::to_vec(&updated_config) else {
            return BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            };
        };
        let updated_entry = match tokio::time::timeout(
            RPC_TIMEOUT,
            remote.rpc.update_subscription(UpdateSubscriptionRequest {
                command_id: uuid::Uuid::now_v7().to_string(),
                key: Some(key.clone()).into(),
                config_json,
                expected_revision: expected_rev,
                ..Default::default()
            }),
        )
        .await
        {
            Ok(Ok(entry)) => entry.into_owned(),
            Ok(Err(err))
                if matches!(
                    err.code,
                    connectrpc::ErrorCode::FailedPrecondition | connectrpc::ErrorCode::Aborted
                ) =>
            {
                return BridgeResult::Error {
                    code: BridgeErrorCode::Conflict,
                    block_reason: None,
                };
            }
            _ => {
                return BridgeResult::Error {
                    code: BridgeErrorCode::Failed,
                    block_reason: None,
                };
            }
        };
        let final_entry = if let Some(en) = enabled
            && let Ok(Ok(toggled)) = tokio::time::timeout(
                RPC_TIMEOUT,
                remote
                    .rpc
                    .set_subscription_enabled(SetSubscriptionEnabledRequest {
                        command_id: uuid::Uuid::now_v7().to_string(),
                        key: Some(key).into(),
                        enabled: en,
                        ..Default::default()
                    }),
            )
            .await
        {
            toggled.into_owned()
        } else {
            updated_entry
        };
        match project_subscription_entry(target_node_id, &final_entry) {
            Some(subscription) => BridgeResult::SubscriptionUpdated { subscription },
            None => BridgeResult::Error {
                code: BridgeErrorCode::Failed,
                block_reason: None,
            },
        }
    }

    async fn handle_external_operation(
        &self,
        target_node_id: &str,
        provider: &str,
        operation: ExternalOperationAction,
    ) -> BridgeResult {
        let target = if target_node_id == self.local_node_id {
            ExternalTarget::Local
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == target_node_id) {
            ExternalTarget::Remote(remote)
        } else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            };
        };

        if let ExternalOperationAction::List {
            target: op_target,
            origin_provider,
            origin_source_target,
            limit,
        } = operation
        {
            return match self
                .handle_external_list(
                    target,
                    target_node_id,
                    provider,
                    op_target.as_deref(),
                    origin_provider
                        .as_deref()
                        .zip(origin_source_target.as_deref()),
                    limit,
                )
                .await
            {
                Ok(operations) => BridgeResult::ExternalOperations { operations },
                Err(code) => BridgeResult::Error {
                    code,
                    block_reason: None,
                },
            };
        }

        let receipt = match operation {
            ExternalOperationAction::Select {
                command_id,
                operation_id,
                account_id,
                route_mode,
                target: op_target,
                action_kind,
                selection_json,
                input_json,
                origin_provider,
                origin_account_id,
                origin_source_target,
                source_label,
                work_external_id,
                source_format_name,
                source_format_version,
                selection_format_name,
                selection_format_version,
                selected_ref_format_name,
                selected_ref_format_version,
                selected_key,
            } => self
                .handle_external_select(
                    target,
                    provider,
                    ExternalSelectParams {
                        command_id,
                        operation_id,
                        account_id: account_id.as_deref(),
                        route_mode: route_mode.as_deref(),
                        target: &op_target,
                        action_kind: &action_kind,
                        selection_json: selection_json.as_deref(),
                        input_json: input_json.as_deref(),
                        origin_provider: origin_provider.as_deref(),
                        origin_account_id: origin_account_id.as_deref(),
                        origin_source_target: origin_source_target.as_deref(),
                        source_label: source_label.as_deref(),
                        work_external_id: work_external_id.as_deref(),
                        source_format_name: &source_format_name,
                        source_format_version,
                        selection_format_name: &selection_format_name,
                        selection_format_version,
                        selected_ref_format_name: &selected_ref_format_name,
                        selected_ref_format_version,
                        selected_key: selected_key.as_deref(),
                    },
                )
                .await
                .map_err(ExternalOpOutcomeError::Code),
            ExternalOperationAction::Quote {
                command_id,
                operation_id,
                expected_revision,
                route_mode,
            } => {
                let route = self.external_route_choice(target, route_mode.as_deref());
                let proto = ExternalQuote {
                    command_id: command_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
                    operation_id,
                    expected_revision,
                    call: Some(ExternalCallOptions {
                        route: Some(route).into(),
                        context: Vec::new(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                };
                self.dispatch_external_quote(target, proto)
                    .await
                    .map_err(ExternalOpOutcomeError::Code)
            }
            ExternalOperationAction::Confirm {
                command_id,
                operation_id,
                expected_revision,
                accept_exact_request,
            } => {
                if !accept_exact_request {
                    return BridgeResult::Error {
                        code: BridgeErrorCode::InvalidRequest,
                        block_reason: None,
                    };
                }
                self.handle_external_confirm(target, command_id, &operation_id, expected_revision)
                    .await
            }
            ExternalOperationAction::Dispatch {
                command_id,
                operation_id,
                expected_revision,
                confirmation_id,
                route_mode,
            } => {
                let route = self.external_route_choice(target, route_mode.as_deref());
                let proto = ExternalDispatch {
                    command_id: command_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
                    operation_id,
                    expected_revision,
                    confirmation_id,
                    call: Some(ExternalCallOptions {
                        route: Some(route).into(),
                        context: Vec::new(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                };
                self.dispatch_external_dispatch(target, proto).await
            }
            ExternalOperationAction::Get { operation_id } => self
                .get_external_receipt(target, &operation_id)
                .await
                .map_err(ExternalOpOutcomeError::Code),
            ExternalOperationAction::Inspect {
                command_id,
                operation_id,
                expected_revision,
                route_mode,
            } => {
                let route = self.external_route_choice(target, route_mode.as_deref());
                let proto = ExternalInspect {
                    command_id: command_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
                    operation_id,
                    expected_revision,
                    call: Some(ExternalCallOptions {
                        route: Some(route).into(),
                        context: Vec::new(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                };
                self.dispatch_external_inspect(target, proto)
                    .await
                    .map_err(ExternalOpOutcomeError::Code)
            }
            ExternalOperationAction::Cancel {
                command_id,
                operation_id,
                expected_revision,
            } => {
                let proto = ExternalCancel {
                    command_id: command_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
                    operation_id,
                    expected_revision,
                    ..Default::default()
                };
                self.dispatch_external_cancel(target, proto)
                    .await
                    .map_err(ExternalOpOutcomeError::Code)
            }
            ExternalOperationAction::Publish {
                command_id,
                operation_id,
                expected_revision,
                ready_digest,
                name,
                route_mode,
            } => {
                self.handle_external_publish(
                    target,
                    command_id,
                    &operation_id,
                    expected_revision,
                    ready_digest.as_deref(),
                    name.as_deref(),
                    route_mode.as_deref(),
                )
                .await
            }
            ExternalOperationAction::List { .. } => unreachable!(),
        };

        match receipt {
            Ok(receipt) => BridgeResult::ExternalOperation {
                result: project_external_receipt(target_node_id, provider, &receipt, None),
            },
            Err(ExternalOpOutcomeError::Uncertain {
                operation_id,
                command_id,
                external_op,
                code,
            }) => BridgeResult::ExternalOperationUncertain {
                target_node_id: target_node_id.to_owned(),
                provider: provider.to_owned(),
                operation_id,
                command_id,
                external_op: external_op.to_owned(),
                code,
            },
            Err(ExternalOpOutcomeError::Code(code)) => BridgeResult::Error {
                code,
                block_reason: None,
            },
        }
    }

    fn external_route_choice(&self, target: ExternalTarget<'_>, mode: Option<&str>) -> RouteChoice {
        let direct = RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        };
        match target {
            ExternalTarget::Local => route_choice_from_mode(mode, &self.local_destination.route),
            ExternalTarget::Remote(remote) => {
                route_choice_from_mode(mode.or(remote.default_route_mode.as_deref()), &direct)
            }
        }
    }

    async fn list_target_plugins(
        &self,
        target: ExternalTarget<'_>,
    ) -> std::result::Result<Vec<Plugin>, BridgeErrorCode> {
        match target {
            ExternalTarget::Local => Ok(self.management.plugins().await.plugins),
            ExternalTarget::Remote(remote) => {
                let plugins_msg =
                    tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_plugins(Empty::default()))
                        .await
                        .map_err(|_| BridgeErrorCode::NodeOffline)?
                        .map_err(map_connect_error)?;
                Ok(plugins_msg.into_owned().plugins)
            }
        }
    }

    async fn inspect_external_session(
        &self,
        target: ExternalTarget<'_>,
        proto: SessionInspect,
        configured_remote_id: &str,
    ) -> std::result::Result<IntegrationExecution, BridgeErrorCode> {
        let inspect_cmd =
            InspectSession::try_from(proto.clone()).map_err(|_| BridgeErrorCode::InvalidRequest)?;
        let receipt = match target {
            ExternalTarget::Local => self
                .management
                .inspect_session(inspect_cmd.clone())
                .await
                .map_err(map_management_failure)?,
            ExternalTarget::Remote(remote) => {
                let resp = tokio::time::timeout(RPC_TIMEOUT, remote.rpc.inspect_session(proto))
                    .await
                    .map_err(|_| BridgeErrorCode::NodeOffline)?
                    .map_err(map_connect_error)?
                    .into_owned();
                SessionReceipt::try_from(resp).map_err(|_| BridgeErrorCode::Failed)?
            }
        };
        let Some(verified_account) = receipt.remote_account.as_ref() else {
            return Err(BridgeErrorCode::NoReadyAccount);
        };
        if configured_remote_id.is_empty() || verified_account.reference.key != configured_remote_id
        {
            return Err(BridgeErrorCode::Conflict);
        }
        let execution = receipt
            .external_execution(&inspect_cmd.request)
            .map_err(|_| BridgeErrorCode::Conflict)?;
        Ok(IntegrationExecution::from(execution))
    }

    async fn handle_external_select(
        &self,
        target: ExternalTarget<'_>,
        provider: &str,
        params: ExternalSelectParams<'_>,
    ) -> std::result::Result<ExternalReceipt, BridgeErrorCode> {
        // Management validates both capabilities against the running executor's descriptor.
        let formats = SelectFormats {
            source: select_format(params.source_format_name, params.source_format_version)?,
            selection: select_format(
                params.selection_format_name,
                params.selection_format_version,
            )?,
            identity: select_format(
                params.selected_ref_format_name,
                params.selected_ref_format_version,
            )?,
        };
        let plugins = self.list_target_plugins(target).await?;
        let plugin = plugins
            .iter()
            .find(|p| p.plugin_id == provider)
            .ok_or(BridgeErrorCode::MissingPlugin)?;
        let origin_provider = params.origin_provider.unwrap_or(provider);
        let origin_plugin = plugins
            .iter()
            .find(|p| p.plugin_id == origin_provider)
            .ok_or(BridgeErrorCode::MissingPlugin)?;

        let (node_id, workspace_id, (account_ref, configured_remote_id, cred_rev)) = match target {
            ExternalTarget::Local => (
                &self.local_node_id,
                &self.local_destination.workspace_id,
                self.resolve_local_external_account(provider, params.account_id)
                    .await?,
            ),
            ExternalTarget::Remote(remote) => (
                &remote.node_id,
                &remote.workspace_id,
                self.resolve_remote_external_account(remote, provider, params.account_id)
                    .await?,
            ),
        };
        let source_ref = self
            .resolve_select_source(target, provider, params.target, params.source_label)
            .await?;

        // Preserve the producing provider's source and account across an executor handoff.
        let origin_account_ref =
            if origin_provider == provider && params.origin_account_id.is_none() {
                account_ref.clone()
            } else {
                self.resolve_origin_account(target, origin_provider, params.origin_account_id)
                    .await?
            };
        let origin_target = params.origin_source_target.unwrap_or(params.target);
        let origin_source_ref = if origin_provider == provider && origin_target == params.target {
            source_ref.clone()
        } else {
            self.resolve_select_source(target, origin_provider, origin_target, params.source_label)
                .await?
        };

        let selection_bytes = resolve_selection_bytes(
            params.target,
            params.action_kind,
            params.selection_json,
            params.input_json,
            params.work_external_id,
        )?;
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&selection_bytes)
            && let Some(key) = value.pointer("/owner/source_key")
            && key.as_str() != Some(origin_target)
        {
            return Err(BridgeErrorCode::Conflict);
        }
        let route = self.external_route_choice(target, params.route_mode);
        let session_inspect = build_session_inspect_proto(
            node_id,
            workspace_id,
            plugin,
            &formats,
            source_ref,
            account_ref,
            cred_rev,
            params.target,
            &selection_bytes,
            route,
        )?;
        let verified_execution = self
            .inspect_external_session(target, session_inspect, &configured_remote_id)
            .await?;

        let proto = build_external_select_proto(
            verified_execution,
            origin_plugin,
            origin_source_ref,
            origin_account_ref,
            &formats,
            params.command_id,
            params.operation_id,
            params.selected_key.unwrap_or(params.target),
            selection_bytes,
        )?;

        match target {
            ExternalTarget::Local => {
                let cmd = SelectOperation::try_from(proto)
                    .map_err(|_| BridgeErrorCode::InvalidRequest)?;
                self.management
                    .select_operation(cmd)
                    .await
                    .map(ExternalReceipt::from)
                    .map_err(map_management_failure)
            }
            ExternalTarget::Remote(remote) => {
                let receipt =
                    tokio::time::timeout(RPC_TIMEOUT, remote.rpc.select_operation(proto.clone()))
                        .await
                        .map_err(|_| BridgeErrorCode::NodeOffline)?
                        .map_err(map_connect_error)?
                        .into_owned();
                if receipt.command_id != proto.command_id
                    || receipt.operation != proto.operation
                    || receipt.binding != proto.execution.binding
                    || receipt.selection != proto.selection
                {
                    return Err(BridgeErrorCode::Conflict);
                }
                Ok(receipt)
            }
        }
    }

    async fn resolve_select_source(
        &self,
        target: ExternalTarget<'_>,
        provider: &str,
        remote_id: &str,
        label: Option<&str>,
    ) -> std::result::Result<IntegrationRecordRef, BridgeErrorCode> {
        let label = label.unwrap_or(remote_id);
        let (workspace_id, record) = match target {
            ExternalTarget::Local => (
                &self.local_destination.workspace_id,
                self.ensure_local_source_record(provider, remote_id, label)
                    .await,
            ),
            ExternalTarget::Remote(remote) => (
                &remote.workspace_id,
                self.ensure_remote_source_record(remote, provider, remote_id, label)
                    .await,
            ),
        };
        let (source, revision) = record.map_err(|_| BridgeErrorCode::Failed)?;
        if !source.enabled
            || source.provider != provider
            || source.remote_id != remote_id
            || source.workspace_id != *workspace_id
        {
            return Err(BridgeErrorCode::Conflict);
        }
        Ok(IntegrationRecordRef {
            id: source.id,
            revision,
            ..Default::default()
        })
    }

    async fn resolve_origin_account(
        &self,
        target: ExternalTarget<'_>,
        provider: &str,
        explicit_account_id: Option<&str>,
    ) -> std::result::Result<IntegrationRecordRef, BridgeErrorCode> {
        const MAX_ACCOUNT_PAGES: usize = 64;
        let mut after = String::new();
        let mut enabled = Vec::new();
        for _ in 0..MAX_ACCOUNT_PAGES {
            let page = Page {
                kind: "account".into(),
                provider: provider.into(),
                after: after.clone(),
                limit: 64,
                ..Default::default()
            };
            let records = match target {
                ExternalTarget::Local => self
                    .management
                    .store
                    .list(page)
                    .await
                    .map_err(|_| BridgeErrorCode::Failed)?,
                ExternalTarget::Remote(remote) => {
                    tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list(page))
                        .await
                        .map_err(|_| BridgeErrorCode::NodeOffline)?
                        .map_err(map_connect_error)?
                        .into_owned()
                }
            };
            for rec in records.records {
                let Some(record::Value::Account(acc)) = rec.value else {
                    continue;
                };
                if !acc.enabled || acc.provider != provider {
                    continue;
                }
                if let Some(requested) = explicit_account_id
                    && acc.id != requested
                {
                    continue;
                }
                enabled.push(IntegrationRecordRef {
                    id: acc.id,
                    revision: rec.revision.max(1),
                    ..Default::default()
                });
            }
            if records.next.is_empty() {
                return match enabled.len() {
                    0 => Err(BridgeErrorCode::NoReadyAccount),
                    1 => Ok(enabled.remove(0)),
                    _ => Err(BridgeErrorCode::AmbiguousAccount),
                };
            }
            if records.next == after {
                return Err(BridgeErrorCode::Failed);
            }
            after = records.next;
        }
        Err(BridgeErrorCode::Failed)
    }

    async fn resolve_local_external_account(
        &self,
        provider: &str,
        explicit_account_id: Option<&str>,
    ) -> std::result::Result<(IntegrationRecordRef, String, u64), BridgeErrorCode> {
        const MAX_ACCOUNT_PAGES: usize = 64;
        let mut after = String::new();
        let mut ready = Vec::new();
        for _ in 0..MAX_ACCOUNT_PAGES {
            let records = self
                .management
                .store
                .list(Page {
                    kind: "account".into(),
                    provider: provider.into(),
                    after: after.clone(),
                    limit: 64,
                    ..Default::default()
                })
                .await
                .map_err(|_| BridgeErrorCode::Failed)?;
            for rec in records.records {
                let Some(record::Value::Account(acc)) = rec.value else {
                    continue;
                };
                if !acc.enabled || acc.provider != provider {
                    continue;
                }
                if let Some(requested) = explicit_account_id
                    && acc.id != requested
                {
                    continue;
                }
                // Fail closed if ANY enabled candidate account's credential lookup fails.
                let status = self
                    .management
                    .store
                    .credential_state(&acc.id)
                    .await
                    .map_err(|_| BridgeErrorCode::Failed)?;
                if !status.present
                    || status.revision == 0
                    || !matches!(status.phase.to_i32(), 0 | 2)
                {
                    continue;
                }
                ready.push((
                    IntegrationRecordRef {
                        id: acc.id,
                        revision: rec.revision.max(1),
                        ..Default::default()
                    },
                    acc.remote_id,
                    status.revision,
                ));
            }
            if records.next.is_empty() {
                return select_single_account(ready);
            }
            if records.next == after {
                return Err(BridgeErrorCode::Failed);
            }
            after = records.next;
        }
        Err(BridgeErrorCode::Failed)
    }

    async fn resolve_remote_external_account(
        &self,
        remote: &RemoteBridgePeer,
        provider: &str,
        explicit_account_id: Option<&str>,
    ) -> std::result::Result<(IntegrationRecordRef, String, u64), BridgeErrorCode> {
        const MAX_ACCOUNT_PAGES: usize = 64;
        let mut after = String::new();
        let mut ready = Vec::new();
        for _ in 0..MAX_ACCOUNT_PAGES {
            let records = tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.list(Page {
                    kind: "account".into(),
                    provider: provider.into(),
                    after: after.clone(),
                    limit: 64,
                    ..Default::default()
                }),
            )
            .await
            .map_err(|_| BridgeErrorCode::NodeOffline)?
            .map_err(map_connect_error)?
            .into_owned();
            for rec in records.records {
                let Some(record::Value::Account(acc)) = rec.value else {
                    continue;
                };
                if !acc.enabled || acc.provider != provider {
                    continue;
                }
                if let Some(requested) = explicit_account_id
                    && acc.id != requested
                {
                    continue;
                }
                // Fail closed if ANY enabled candidate account's credential lookup fails or times out.
                let status = tokio::time::timeout(
                    RPC_TIMEOUT,
                    remote.rpc.credential_state(AccountKey {
                        account_id: acc.id.clone(),
                        ..Default::default()
                    }),
                )
                .await
                .map_err(|_| BridgeErrorCode::NodeOffline)?
                .map_err(map_connect_error)?
                .into_owned();
                if !status.present
                    || status.revision == 0
                    || !matches!(status.phase.to_i32(), 0 | 2)
                {
                    continue;
                }
                ready.push((
                    IntegrationRecordRef {
                        id: acc.id,
                        revision: rec.revision.max(1),
                        ..Default::default()
                    },
                    acc.remote_id,
                    status.revision,
                ));
            }
            if records.next.is_empty() {
                return select_single_account(ready);
            }
            if records.next == after {
                return Err(BridgeErrorCode::Failed);
            }
            after = records.next;
        }
        Err(BridgeErrorCode::Failed)
    }

    async fn handle_external_confirm(
        &self,
        target: ExternalTarget<'_>,
        command_id: Option<String>,
        operation_id: &str,
        expected_revision: u64,
    ) -> std::result::Result<ExternalReceipt, ExternalOpOutcomeError> {
        let current = self
            .get_external_receipt(target, operation_id)
            .await
            .map_err(ExternalOpOutcomeError::Code)?;
        let proto_quote = current
            .quote
            .into_option()
            .ok_or(ExternalOpOutcomeError::Code(BridgeErrorCode::Conflict))?;
        let is_fresh_confirm = current.revision == expected_revision
            && current.state.to_i32() == ExternalState::EXTERNAL_STATE_QUOTED as i32
            && current.consent.as_option().is_none()
            && proto_quote.operation_revision == expected_revision;
        let is_exact_idempotent_replay = command_id.as_deref().is_some_and(|cid| {
            proto_quote.operation_revision == expected_revision
                && current.revision >= expected_revision.saturating_add(1)
                && current
                    .consent
                    .as_option()
                    .is_some_and(|c| c.confirmation_id == cid)
        });
        if (!is_fresh_confirm && !is_exact_idempotent_replay)
            || (is_fresh_confirm && !extract_quote_summary(&proto_quote).preview_complete)
        {
            return Err(ExternalOpOutcomeError::Code(BridgeErrorCode::Conflict));
        }
        let quote = try_from_with_anchor(
            |r: &OperationReceipt| r.quote.as_ref().expect("anchor type"),
            proto_quote.clone(),
        )
        .map_err(|_| ExternalOpOutcomeError::Code(BridgeErrorCode::Conflict))?;
        let quote_digest = canonical_integration_digest(&quote)
            .ok_or(ExternalOpOutcomeError::Code(BridgeErrorCode::Failed))?;
        let confirmation_digest = canonical_integration_digest(&quote.confirmation)
            .ok_or(ExternalOpOutcomeError::Code(BridgeErrorCode::Failed))?;
        let confirmation_id = command_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
        let proto = ExternalConfirm {
            command_id: confirmation_id.clone(),
            operation_id: operation_id.to_owned(),
            expected_revision,
            accept_exact_request: true,
            consent: Some(ExternalConsent {
                confirmation_id: confirmation_id.clone(),
                operation_revision: proto_quote.operation_revision,
                quote_digest: Some(IntegrationDigest {
                    value: quote_digest.to_vec(),
                    ..Default::default()
                })
                .into(),
                request_digest: proto_quote.request_digest,
                confirmation_digest: Some(IntegrationDigest {
                    value: confirmation_digest.to_vec(),
                    ..Default::default()
                })
                .into(),
                previous_confirmation: proto_quote.previous_confirmation,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        match target {
            ExternalTarget::Local => {
                let cmd = ConfirmOperation::try_from(proto)
                    .map_err(|_| ExternalOpOutcomeError::Code(BridgeErrorCode::InvalidRequest))?;
                self.management
                    .confirm_operation(cmd)
                    .await
                    .map(ExternalReceipt::from)
                    .map_err(|e| ExternalOpOutcomeError::Code(map_management_failure(e)))
            }
            ExternalTarget::Remote(remote) => {
                match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.confirm_operation(proto)).await {
                    Ok(Ok(resp)) => Ok(resp.into_owned()),
                    Ok(Err(err)) if is_uncertain_connect_error(&err) => {
                        Err(ExternalOpOutcomeError::Uncertain {
                            operation_id: operation_id.to_owned(),
                            command_id: confirmation_id,
                            external_op: "confirm",
                            code: BridgeErrorCode::Unconfirmed,
                        })
                    }
                    Ok(Err(err)) => Err(ExternalOpOutcomeError::Code(map_connect_error(err))),
                    Err(_) => Err(ExternalOpOutcomeError::Uncertain {
                        operation_id: operation_id.to_owned(),
                        command_id: confirmation_id,
                        external_op: "confirm",
                        code: BridgeErrorCode::Unconfirmed,
                    }),
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_external_publish(
        &self,
        target: ExternalTarget<'_>,
        command_id: Option<String>,
        operation_id: &str,
        expected_revision: u64,
        ready_digest_hex: Option<&str>,
        name: Option<&str>,
        route_mode: Option<&str>,
    ) -> std::result::Result<ExternalReceipt, ExternalOpOutcomeError> {
        let (ready_digest_bytes, fallback_name) = if let Some(hex) = ready_digest_hex {
            (
                decode_hex_digest(hex).map_err(ExternalOpOutcomeError::Code)?,
                None,
            )
        } else {
            let current = self
                .get_external_receipt(target, operation_id)
                .await
                .map_err(ExternalOpOutcomeError::Code)?;
            let observation = current
                .observation
                .into_option()
                .ok_or(ExternalOpOutcomeError::Code(BridgeErrorCode::Conflict))?;
            let Some(external_inspection::Outcome::Ready(ready_proto)) = observation.outcome else {
                return Err(ExternalOpOutcomeError::Code(BridgeErrorCode::Conflict));
            };
            let fallback = ready_proto
                .target
                .as_option()
                .map(|t| t.display_name.clone())
                .filter(|s| !s.is_empty());
            let ready = try_from_with_anchor(
                |r: &OperationReceipt| &r.publication.as_ref().expect("anchor type").ready,
                (*ready_proto).clone(),
            )
            .map_err(|_| ExternalOpOutcomeError::Code(BridgeErrorCode::Conflict))?;
            let digest = canonical_integration_digest(&ready)
                .ok_or(ExternalOpOutcomeError::Code(BridgeErrorCode::Failed))?;
            (digest, fallback)
        };
        let (parent_item_id, max_file_bytes) = match target {
            ExternalTarget::Local => (
                self.local_destination.parent_item_id.clone(),
                self.local_destination.max_file_bytes,
            ),
            ExternalTarget::Remote(remote) => {
                (remote.parent_item_id.clone(), remote.max_file_bytes)
            }
        };
        let item_name = name
            .map(str::to_owned)
            .or(fallback_name)
            .unwrap_or_else(|| "external-item".into());
        let route = self.external_route_choice(target, route_mode);
        let effective_command_id = command_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
        let proto = ExternalPublish {
            command_id: effective_command_id.clone(),
            operation_id: operation_id.to_owned(),
            expected_revision,
            ready_digest: Some(IntegrationDigest {
                value: ready_digest_bytes.to_vec(),
                ..Default::default()
            })
            .into(),
            publication_scope: format!("external:{operation_id}"),
            parent_item_id,
            name: dispatch::entry_name(&item_name),
            max_file_bytes,
            call: Some(ExternalCallOptions {
                route: Some(route).into(),
                context: Vec::new(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        match target {
            ExternalTarget::Local => {
                let cmd = PublishOperation::try_from(proto)
                    .map_err(|_| ExternalOpOutcomeError::Code(BridgeErrorCode::InvalidRequest))?;
                self.management
                    .publish_operation(cmd)
                    .await
                    .map(ExternalReceipt::from)
                    .map_err(|e| ExternalOpOutcomeError::Code(map_management_failure(e)))
            }
            ExternalTarget::Remote(remote) => {
                match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.publish_operation(proto)).await {
                    Ok(Ok(resp)) => Ok(resp.into_owned()),
                    Ok(Err(err)) if is_uncertain_connect_error(&err) => {
                        Err(ExternalOpOutcomeError::Uncertain {
                            operation_id: operation_id.to_owned(),
                            command_id: effective_command_id,
                            external_op: "publish",
                            code: BridgeErrorCode::Unconfirmed,
                        })
                    }
                    Ok(Err(err)) => Err(ExternalOpOutcomeError::Code(map_connect_error(err))),
                    Err(_) => Err(ExternalOpOutcomeError::Uncertain {
                        operation_id: operation_id.to_owned(),
                        command_id: effective_command_id,
                        external_op: "publish",
                        code: BridgeErrorCode::Unconfirmed,
                    }),
                }
            }
        }
    }

    async fn handle_external_list(
        &self,
        target: ExternalTarget<'_>,
        target_node_id: &str,
        provider: &str,
        op_target: Option<&str>,
        origin: Option<(&str, &str)>,
        limit: Option<u32>,
    ) -> std::result::Result<Vec<ExternalOperationResult>, BridgeErrorCode> {
        let cap = limit.unwrap_or(32).clamp(1, 128);
        let expected_origin = if let Some((owner, key)) = origin {
            let Some(id) = self.lookup_source_id(target, owner, key).await else {
                return Ok(Vec::new());
            };
            Some((owner, id))
        } else {
            None
        };
        let mut sources: Vec<(String, String)> = Vec::new();
        if let Some(remote_id) = op_target {
            let lookup = match target {
                ExternalTarget::Local => self
                    .management
                    .store
                    .lookup_remote(RemoteKey {
                        kind: "source".into(),
                        provider: provider.into(),
                        workspace_id: self.local_destination.workspace_id.clone(),
                        remote_id: remote_id.into(),
                        ..Default::default()
                    })
                    .await
                    .map(Some)
                    .or_else(|e| match e {
                        trove_management::Error::NotFound => Ok(None),
                        _ => Err(BridgeErrorCode::Failed),
                    })?,
                ExternalTarget::Remote(remote) => match tokio::time::timeout(
                    RPC_TIMEOUT,
                    remote.rpc.lookup_remote(RemoteKey {
                        kind: "source".into(),
                        provider: provider.into(),
                        workspace_id: remote.workspace_id.clone(),
                        remote_id: remote_id.into(),
                        ..Default::default()
                    }),
                )
                .await
                {
                    Ok(Ok(resp)) => Some(resp.into_owned()),
                    Ok(Err(err)) if err.code == connectrpc::ErrorCode::NotFound => None,
                    Ok(Err(err)) => return Err(map_connect_error(err)),
                    Err(_) => return Err(BridgeErrorCode::NodeOffline),
                },
            };
            if let Some(rec) = lookup
                && let Some(record::Value::Source(src)) = rec.value
                && !src.id.is_empty()
            {
                sources.push((src.id, src.remote_id));
            }
        } else {
            const MAX_SOURCE_PAGES: usize = 8;
            let workspace_id = match target {
                ExternalTarget::Local => self.local_destination.workspace_id.as_str(),
                ExternalTarget::Remote(remote) => remote.workspace_id.as_str(),
            };
            let mut after = String::new();
            for _ in 0..MAX_SOURCE_PAGES {
                let page = Page {
                    kind: "source".into(),
                    provider: provider.into(),
                    after: after.clone(),
                    limit: 64,
                    ..Default::default()
                };
                let records = match target {
                    ExternalTarget::Local => self
                        .management
                        .store
                        .list(page)
                        .await
                        .map_err(|_| BridgeErrorCode::Failed)?,
                    ExternalTarget::Remote(remote) => {
                        tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list(page))
                            .await
                            .map_err(|_| BridgeErrorCode::NodeOffline)?
                            .map_err(map_connect_error)?
                            .into_owned()
                    }
                };
                for rec in records.records {
                    if let Some(record::Value::Source(src)) = rec.value
                        && src.provider == provider
                        && src.workspace_id == workspace_id
                        && !src.id.is_empty()
                    {
                        sources.push((src.id, src.remote_id));
                    }
                }
                if records.next.is_empty() || records.next == after {
                    break;
                }
                after = records.next;
            }
        }

        let mut results = Vec::new();
        for (source_id, source_remote_id) in sources {
            let mut request = ExternalPage {
                source_id,
                limit: cap - results.len() as u32,
                ..Default::default()
            };
            loop {
                let page: api::ExternalOperations = match target {
                    ExternalTarget::Local => {
                        let Ok(page) = OperationPage::try_from(request.clone()) else {
                            break;
                        };
                        self.management
                            .list_operations(page)
                            .await
                            .map_err(map_management_failure)?
                            .into()
                    }
                    ExternalTarget::Remote(remote) => tokio::time::timeout(
                        RPC_TIMEOUT,
                        remote.rpc.list_operations(request.clone()),
                    )
                    .await
                    .map_err(|_| BridgeErrorCode::NodeOffline)?
                    .map_err(map_connect_error)?
                    .into_owned(),
                };
                for receipt in page.operations {
                    // Two works can share a download target. Resume only this origin's operation.
                    if let Some((provider_id, source_id)) = &expected_origin {
                        let Some(origin) = receipt
                            .selection
                            .as_option()
                            .and_then(|s| s.origin.as_option())
                        else {
                            continue;
                        };
                        if !origin
                            .provider
                            .as_option()
                            .is_some_and(|p| p.provider_id == *provider_id)
                            || !origin
                                .source
                                .as_option()
                                .is_some_and(|s| &s.id == source_id)
                        {
                            continue;
                        }
                    }
                    results.push(project_external_receipt(
                        target_node_id,
                        provider,
                        &receipt,
                        Some(source_remote_id.clone()),
                    ));
                    if results.len() == cap as usize {
                        return Ok(results);
                    }
                }
                let Some(next) = page.next else {
                    break;
                };
                if next.is_empty() || request.after.as_ref().is_some_and(|after| &next <= after) {
                    return Err(BridgeErrorCode::Failed);
                }
                request.after = Some(next);
            }
        }
        Ok(results)
    }

    async fn get_external_receipt(
        &self,
        target: ExternalTarget<'_>,
        operation_id: &str,
    ) -> std::result::Result<ExternalReceipt, BridgeErrorCode> {
        match target {
            ExternalTarget::Local => {
                let op_uuid = uuid::Uuid::parse_str(operation_id)
                    .map_err(|_| BridgeErrorCode::InvalidRequest)?;
                self.management
                    .get_operation(op_uuid)
                    .await
                    .map(ExternalReceipt::from)
                    .map_err(map_management_failure)
            }
            ExternalTarget::Remote(remote) => tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.get_operation(ManagementExternalId {
                    operation_id: operation_id.to_owned(),
                    ..Default::default()
                }),
            )
            .await
            .map_err(|_| BridgeErrorCode::NodeOffline)?
            .map(|r| r.into_owned())
            .map_err(map_connect_error),
        }
    }

    async fn dispatch_external_quote(
        &self,
        target: ExternalTarget<'_>,
        proto: ExternalQuote,
    ) -> std::result::Result<ExternalReceipt, BridgeErrorCode> {
        match target {
            ExternalTarget::Local => {
                let cmd =
                    QuoteOperation::try_from(proto).map_err(|_| BridgeErrorCode::InvalidRequest)?;
                self.management
                    .quote_operation(cmd)
                    .await
                    .map(ExternalReceipt::from)
                    .map_err(map_management_failure)
            }
            ExternalTarget::Remote(remote) => {
                tokio::time::timeout(RPC_TIMEOUT, remote.rpc.quote_operation(proto))
                    .await
                    .map_err(|_| BridgeErrorCode::NodeOffline)?
                    .map(|r| r.into_owned())
                    .map_err(map_connect_error)
            }
        }
    }

    async fn dispatch_external_dispatch(
        &self,
        target: ExternalTarget<'_>,
        proto: ExternalDispatch,
    ) -> std::result::Result<ExternalReceipt, ExternalOpOutcomeError> {
        let op_id = proto.operation_id.clone();
        let cmd_id = proto.command_id.clone();
        match target {
            ExternalTarget::Local => {
                let cmd = DispatchOperation::try_from(proto)
                    .map_err(|_| ExternalOpOutcomeError::Code(BridgeErrorCode::InvalidRequest))?;
                self.management
                    .dispatch_operation(cmd)
                    .await
                    .map(ExternalReceipt::from)
                    .map_err(|e| ExternalOpOutcomeError::Code(map_management_failure(e)))
            }
            ExternalTarget::Remote(remote) => {
                match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.dispatch_operation(proto)).await
                {
                    Ok(Ok(resp)) => Ok(resp.into_owned()),
                    Ok(Err(err)) if is_uncertain_connect_error(&err) => {
                        Err(ExternalOpOutcomeError::Uncertain {
                            operation_id: op_id,
                            command_id: cmd_id,
                            external_op: "dispatch",
                            code: BridgeErrorCode::Unconfirmed,
                        })
                    }
                    Ok(Err(err)) => Err(ExternalOpOutcomeError::Code(map_connect_error(err))),
                    Err(_) => Err(ExternalOpOutcomeError::Uncertain {
                        operation_id: op_id,
                        command_id: cmd_id,
                        external_op: "dispatch",
                        code: BridgeErrorCode::Unconfirmed,
                    }),
                }
            }
        }
    }

    async fn dispatch_external_inspect(
        &self,
        target: ExternalTarget<'_>,
        proto: ExternalInspect,
    ) -> std::result::Result<ExternalReceipt, BridgeErrorCode> {
        match target {
            ExternalTarget::Local => {
                let cmd = InspectOperation::try_from(proto)
                    .map_err(|_| BridgeErrorCode::InvalidRequest)?;
                self.management
                    .inspect_operation(cmd)
                    .await
                    .map(ExternalReceipt::from)
                    .map_err(map_management_failure)
            }
            ExternalTarget::Remote(remote) => {
                tokio::time::timeout(RPC_TIMEOUT, remote.rpc.inspect_operation(proto))
                    .await
                    .map_err(|_| BridgeErrorCode::NodeOffline)?
                    .map(|r| r.into_owned())
                    .map_err(map_connect_error)
            }
        }
    }

    async fn dispatch_external_cancel(
        &self,
        target: ExternalTarget<'_>,
        proto: ExternalCancel,
    ) -> std::result::Result<ExternalReceipt, BridgeErrorCode> {
        match target {
            ExternalTarget::Local => {
                let cmd = CancelOperation::try_from(proto)
                    .map_err(|_| BridgeErrorCode::InvalidRequest)?;
                self.management
                    .cancel_operation(cmd)
                    .await
                    .map(ExternalReceipt::from)
                    .map_err(map_management_failure)
            }
            ExternalTarget::Remote(remote) => {
                tokio::time::timeout(RPC_TIMEOUT, remote.rpc.cancel_operation(proto))
                    .await
                    .map_err(|_| BridgeErrorCode::NodeOffline)?
                    .map(|r| r.into_owned())
                    .map_err(map_connect_error)
            }
        }
    }

    async fn ensure_local_source_record(
        &self,
        plugin_id: &str,
        remote_id: &str,
        display_name: &str,
    ) -> Result<(Source, u64)> {
        let workspace_id = validate_bridge_workspace_id(&self.local_destination.workspace_id)?;
        let key = RemoteKey {
            kind: "source".into(),
            provider: plugin_id.into(),
            workspace_id: workspace_id.to_owned(),
            remote_id: remote_id.into(),
            ..Default::default()
        };
        match self.management.store.lookup_remote(key).await {
            Ok(rec) => match rec.value {
                Some(record::Value::Source(s)) => Ok((*s, rec.revision.max(1))),
                _ => Err(trove_management::Error::Schema.into()),
            },
            Err(trove_management::Error::NotFound) => {
                let source = Source {
                    id: uuid::Uuid::now_v7().to_string(),
                    workspace_id: self.local_destination.workspace_id.clone(),
                    provider: plugin_id.into(),
                    remote_id: remote_id.into(),
                    label: "Browser capture".into(),
                    entry_name: dispatch::entry_name(display_name),
                    parent_item_id: self.local_destination.parent_item_id.clone(),
                    enabled: true,
                    execution_node_id: self.local_node_id.clone(),
                    ..Default::default()
                };
                let receipt = self
                    .management
                    .store
                    .mutate(Mutation {
                        command_id: uuid::Uuid::now_v7().to_string(),
                        record: Some(Record {
                            value: Some(record::Value::Source(Box::new(source.clone()))),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .await?;
                let rev = receipt.record.as_option().map_or(1, |r| r.revision.max(1));
                Ok((source, rev))
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn ensure_local_source(
        &self,
        plugin_id: &str,
        remote_id: &str,
        display_name: &str,
    ) -> Result<Source> {
        self.ensure_local_source_record(plugin_id, remote_id, display_name)
            .await
            .map(|(source, _)| source)
    }

    async fn ensure_remote_source_record(
        &self,
        remote: &RemoteBridgePeer,
        plugin_id: &str,
        remote_id: &str,
        display_name: &str,
    ) -> Result<(Source, u64)> {
        let workspace_id = validate_bridge_workspace_id(&remote.workspace_id)?;
        let key = RemoteKey {
            kind: "source".into(),
            provider: plugin_id.into(),
            workspace_id: workspace_id.to_owned(),
            remote_id: remote_id.into(),
            ..Default::default()
        };
        match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.lookup_remote(key)).await {
            Ok(Ok(rec)) => {
                let owned = rec.into_owned();
                match owned.value {
                    Some(record::Value::Source(s)) => Ok((*s, owned.revision.max(1))),
                    _ => Err(trove_management::Error::Schema.into()),
                }
            }
            Err(_) => Err(Error::Invalid("remote source lookup timed out")),
            Ok(Err(error)) if error.code != connectrpc::ErrorCode::NotFound => Err(error.into()),
            Ok(Err(_)) => {
                let source = Source {
                    id: uuid::Uuid::now_v7().to_string(),
                    workspace_id: remote.workspace_id.clone(),
                    provider: plugin_id.into(),
                    remote_id: remote_id.into(),
                    label: "Browser capture".into(),
                    entry_name: dispatch::entry_name(display_name),
                    parent_item_id: remote.parent_item_id.clone(),
                    enabled: true,
                    execution_node_id: remote.node_id.clone(),
                    ..Default::default()
                };
                let receipt = tokio::time::timeout(
                    RPC_TIMEOUT,
                    remote.rpc.mutate(Mutation {
                        command_id: uuid::Uuid::now_v7().to_string(),
                        record: Some(Record {
                            value: Some(record::Value::Source(Box::new(source.clone()))),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    }),
                )
                .await
                .map_err(|_| Error::Invalid("remote source mutation timed out"))??
                .into_owned();
                let rev = receipt.record.as_option().map_or(1, |r| r.revision.max(1));
                Ok((source, rev))
            }
        }
    }

    async fn ensure_remote_source(
        &self,
        remote: &RemoteBridgePeer,
        plugin_id: &str,
        remote_id: &str,
        display_name: &str,
    ) -> Result<Source> {
        self.ensure_remote_source_record(remote, plugin_id, remote_id, display_name)
            .await
            .map(|(source, _)| source)
    }
}

#[derive(Clone, Copy)]
enum ExternalTarget<'a> {
    Local,
    Remote(&'a RemoteBridgePeer),
}

enum ExternalOpOutcomeError {
    Code(BridgeErrorCode),
    Uncertain {
        operation_id: String,
        command_id: String,
        external_op: &'static str,
        code: BridgeErrorCode,
    },
}

struct ExternalSelectParams<'a> {
    command_id: Option<String>,
    operation_id: Option<String>,
    account_id: Option<&'a str>,
    route_mode: Option<&'a str>,
    target: &'a str,
    action_kind: &'a str,
    selection_json: Option<&'a str>,
    input_json: Option<&'a str>,
    origin_provider: Option<&'a str>,
    origin_account_id: Option<&'a str>,
    origin_source_target: Option<&'a str>,
    source_label: Option<&'a str>,
    work_external_id: Option<&'a str>,
    source_format_name: &'a str,
    source_format_version: u32,
    selection_format_name: &'a str,
    selection_format_version: u32,
    selected_ref_format_name: &'a str,
    selected_ref_format_version: u32,
    selected_key: Option<&'a str>,
}

struct SelectFormats {
    source: IntegrationFormat,
    selection: IntegrationFormat,
    identity: IntegrationFormat,
}

fn select_single_account(
    mut ready: Vec<(IntegrationRecordRef, String, u64)>,
) -> std::result::Result<(IntegrationRecordRef, String, u64), BridgeErrorCode> {
    match ready.len() {
        0 => Err(BridgeErrorCode::NoReadyAccount),
        1 => Ok(ready.remove(0)),
        _ => Err(BridgeErrorCode::AmbiguousAccount),
    }
}

fn canonical_integration_digest<T: serde::Serialize>(value: &T) -> Option<[u8; 32]> {
    let bytes = serde_json::to_vec(value).ok()?;
    Some(*blake3::hash(&bytes).as_bytes())
}

fn try_from_with_anchor<A, P, T>(
    _anchor: fn(&A) -> &T,
    proto: P,
) -> std::result::Result<T, trove_management::Error>
where
    T: TryFrom<P, Error = trove_management::Error>,
{
    T::try_from(proto)
}

fn decode_hex_digest(value: &str) -> std::result::Result<[u8; 32], BridgeErrorCode> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(BridgeErrorCode::InvalidRequest);
    }
    let mut out = [0_u8; 32];
    for (idx, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&value[idx * 2..idx * 2 + 2], 16)
            .map_err(|_| BridgeErrorCode::InvalidRequest)?;
    }
    Ok(out)
}

fn encode_hex_digest(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn select_format(
    name: &str,
    version: u32,
) -> std::result::Result<IntegrationFormat, BridgeErrorCode> {
    if version != 1 || trove_browser_contract::text(name, 128).is_err() {
        return Err(BridgeErrorCode::InvalidRequest);
    }
    Ok(IntegrationFormat {
        name: name.to_owned(),
        version,
        ..Default::default()
    })
}

fn resolve_selection_bytes(
    target: &str,
    action_kind: &str,
    selection_json: Option<&str>,
    input_json: Option<&str>,
    work_external_id: Option<&str>,
) -> std::result::Result<Vec<u8>, BridgeErrorCode> {
    if let (Some(a), Some(b)) = (selection_json, input_json)
        && a != b
    {
        return Err(BridgeErrorCode::InvalidRequest);
    }
    if let Some(raw) = selection_json.or(input_json) {
        if serde_json::from_str::<serde_json::Value>(raw).is_err() {
            return Err(BridgeErrorCode::InvalidRequest);
        }
        let bytes = raw.as_bytes().to_vec();
        if bytes.is_empty() || bytes.len() > 32 * 1024 {
            return Err(BridgeErrorCode::InvalidRequest);
        }
        return Ok(bytes);
    }
    let mut selection_obj = serde_json::Map::new();
    selection_obj.insert("action_kind".into(), serde_json::json!(action_kind));
    selection_obj.insert("target".into(), serde_json::json!(target));
    if let Some(work_id) = work_external_id {
        selection_obj.insert("work_external_id".into(), serde_json::json!(work_id));
    }
    serde_json::to_vec(&selection_obj).map_err(|_| BridgeErrorCode::InvalidRequest)
}

#[allow(clippy::too_many_arguments)]
fn build_session_inspect_proto(
    node_id: &str,
    workspace_id: &str,
    plugin: &Plugin,
    formats: &SelectFormats,
    source_ref: IntegrationRecordRef,
    account_ref: IntegrationRecordRef,
    credential_revision: u64,
    target: &str,
    selection_bytes: &[u8],
    route: RouteChoice,
) -> std::result::Result<SessionInspect, BridgeErrorCode> {
    let source_bytes = target.as_bytes().to_vec();
    let selection_digest = *blake3::hash(selection_bytes).as_bytes();
    let source_digest = *blake3::hash(&source_bytes).as_bytes();
    let proto_provider = IntegrationProvider {
        provider_id: plugin.plugin_id.clone(),
        artifact: plugin.artifact.clone(),
        ..Default::default()
    };
    let proto_binding = IntegrationBinding {
        workspace_id: workspace_id.to_owned(),
        node_id: node_id.to_owned(),
        provider: Some(proto_provider).into(),
        source: Some(source_ref).into(),
        account: Some(account_ref).into(),
        remote_account: Default::default(),
        credential_revision,
        subscription: Default::default(),
        association: Default::default(),
        selection_digest: Some(IntegrationDigest {
            value: selection_digest.to_vec(),
            ..Default::default()
        })
        .into(),
        identity_format: Some(formats.identity.clone()).into(),
        capability: IntegrationCapability::INTEGRATION_CAPABILITY_SESSION.into(),
        capability_version: 1,
        state_format: Some(formats.source.clone()).into(),
        ..Default::default()
    };
    let frozen_binding =
        try_from_with_anchor(|r: &OperationReceipt| &r.binding, proto_binding.clone())
            .map_err(|_| BridgeErrorCode::InvalidRequest)?;
    let binding_scope =
        canonical_integration_digest(&("trove.integration.v1/binding", &frozen_binding))
            .ok_or(BridgeErrorCode::Failed)?;

    Ok(SessionInspect {
        command_id: uuid::Uuid::now_v7().to_string(),
        execution: Some(IntegrationExecution {
            binding: Some(proto_binding).into(),
            source: Some(IntegrationStatePart {
                format: Some(formats.source.clone()).into(),
                scope: Some(IntegrationDigest {
                    value: binding_scope.to_vec(),
                    ..Default::default()
                })
                .into(),
                length: source_bytes.len() as u32,
                digest: Some(IntegrationDigest {
                    value: source_digest.to_vec(),
                    ..Default::default()
                })
                .into(),
                value: source_bytes,
                ..Default::default()
            })
            .into(),
            selection: Some(IntegrationStatePart {
                format: Some(formats.selection.clone()).into(),
                scope: Some(IntegrationDigest {
                    value: binding_scope.to_vec(),
                    ..Default::default()
                })
                .into(),
                length: selection_bytes.len() as u32,
                digest: Some(IntegrationDigest {
                    value: selection_digest.to_vec(),
                    ..Default::default()
                })
                .into(),
                value: selection_bytes.to_vec(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .into(),
        route: Some(route).into(),
        context: Vec::new(),
        ..Default::default()
    })
}

#[allow(clippy::too_many_arguments)]
fn build_external_select_proto(
    verified_execution: IntegrationExecution,
    origin_plugin: &Plugin,
    origin_source_ref: IntegrationRecordRef,
    origin_account_ref: IntegrationRecordRef,
    formats: &SelectFormats,
    command_id: Option<String>,
    operation_id: Option<String>,
    selected_key: &str,
    selection_bytes: Vec<u8>,
) -> std::result::Result<ExternalSelect, BridgeErrorCode> {
    let selection_digest = *blake3::hash(&selection_bytes).as_bytes();
    let proto_origin = ExternalMaterialOrigin {
        provider: Some(IntegrationProvider {
            provider_id: origin_plugin.plugin_id.clone(),
            artifact: origin_plugin.artifact.clone(),
            ..Default::default()
        })
        .into(),
        source: Some(origin_source_ref).into(),
        account: Some(origin_account_ref).into(),
        selection_id: uuid::Uuid::now_v7().to_string(),
        ..Default::default()
    };
    let origin = try_from_with_anchor(
        |r: &OperationReceipt| &r.selection.origin,
        proto_origin.clone(),
    )
    .map_err(|_| BridgeErrorCode::InvalidRequest)?;
    let origin_scope =
        canonical_integration_digest(&("trove.integration.v1/material-origin", &origin))
            .ok_or(BridgeErrorCode::Failed)?;

    let selected_ref = IntegrationReference {
        format: Some(formats.identity.clone()).into(),
        key: selected_key.to_owned(),
        ..Default::default()
    };
    Ok(ExternalSelect {
        command_id: command_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
        operation: Some(ExternalOperationRef {
            id: operation_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
            key: Some(selected_ref.clone()).into(),
            ..Default::default()
        })
        .into(),
        execution: Some(verified_execution).into(),
        selection: Some(ExternalSelectedMaterial {
            origin: Some(proto_origin).into(),
            selected: Some(selected_ref).into(),
            material: Some(IntegrationMaterial {
                format: Some(formats.selection.clone()).into(),
                scope: Some(IntegrationDigest {
                    value: origin_scope.to_vec(),
                    ..Default::default()
                })
                .into(),
                length: selection_bytes.len() as u32,
                digest: Some(IntegrationDigest {
                    value: selection_digest.to_vec(),
                    ..Default::default()
                })
                .into(),
                value: selection_bytes,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
}

fn is_uncertain_connect_error(error: &connectrpc::ConnectError) -> bool {
    matches!(
        error.code,
        connectrpc::ErrorCode::Unavailable
            | connectrpc::ErrorCode::DeadlineExceeded
            | connectrpc::ErrorCode::Canceled
            | connectrpc::ErrorCode::Unknown
            | connectrpc::ErrorCode::Internal
            | connectrpc::ErrorCode::ResourceExhausted
            | connectrpc::ErrorCode::DataLoss
    )
}

fn map_management_error(error: trove_management::Error) -> BridgeErrorCode {
    match error {
        trove_management::Error::NotFound => BridgeErrorCode::NotFound,
        trove_management::Error::Conflict | trove_management::Error::Disabled => {
            BridgeErrorCode::Conflict
        }
        trove_management::Error::Invalid(_) | trove_management::Error::IntegrationProtocol(_) => {
            BridgeErrorCode::InvalidRequest
        }
        trove_management::Error::Catalog(err) => map_connect_error((*err).clone()),
        _ => BridgeErrorCode::Failed,
    }
}

fn map_management_failure(failure: trove_management::Failure) -> BridgeErrorCode {
    map_management_error(failure.cause)
}

fn map_connect_error(error: connectrpc::ConnectError) -> BridgeErrorCode {
    match error.code {
        connectrpc::ErrorCode::NotFound => BridgeErrorCode::NotFound,
        connectrpc::ErrorCode::FailedPrecondition
        | connectrpc::ErrorCode::Aborted
        | connectrpc::ErrorCode::AlreadyExists => BridgeErrorCode::Conflict,
        connectrpc::ErrorCode::InvalidArgument => BridgeErrorCode::InvalidRequest,
        connectrpc::ErrorCode::Unavailable | connectrpc::ErrorCode::DeadlineExceeded => {
            BridgeErrorCode::NodeOffline
        }
        _ => BridgeErrorCode::Failed,
    }
}

fn project_external_state(state: i32) -> ExternalOperationState {
    match state {
        1 => ExternalOperationState::Selected,
        2 => ExternalOperationState::Quoted,
        3 => ExternalOperationState::DispatchFenced,
        4 => ExternalOperationState::Accepted,
        5 => ExternalOperationState::NeedConfirm,
        6 => ExternalOperationState::Rejected,
        7 => ExternalOperationState::NotSent,
        9 => ExternalOperationState::Withdrawn,
        _ => ExternalOperationState::Unknown,
    }
}

fn sanitize_single_line(raw: &str, max_chars: usize) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if cleaned.is_empty() {
        return None;
    }
    Some(cleaned.chars().take(max_chars).collect())
}

fn json_string_or_number(
    obj: &serde_json::Map<String, serde_json::Value>,
    keys: &[&str],
    max_chars: usize,
) -> Option<String> {
    for key in keys {
        let Some(val) = obj.get(*key) else { continue };
        match val {
            serde_json::Value::String(s) => {
                if let Some(clean) = sanitize_single_line(s, max_chars) {
                    return Some(clean);
                }
            }
            serde_json::Value::Number(n) => {
                if let Some(clean) = sanitize_single_line(&n.to_string(), max_chars) {
                    return Some(clean);
                }
            }
            _ => {}
        }
    }
    None
}

fn json_u64(obj: &serde_json::Map<String, serde_json::Value>, keys: &[&str]) -> Option<u64> {
    for key in keys {
        let Some(val) = obj.get(*key) else { continue };
        if let Some(n) = val.as_u64() {
            return Some(n);
        }
        if let Some(s) = val.as_str()
            && let Ok(n) = s.trim().parse::<u64>()
        {
            return Some(n);
        }
    }
    None
}

fn json_expiry_ms(obj: &serde_json::Map<String, serde_json::Value>) -> Option<u64> {
    for (key, is_ms) in [
        ("expires_at_ms", true),
        ("expire_at_ms", true),
        ("expires_at", false),
        ("expire_at", false),
    ] {
        let Some(raw) = json_u64(obj, &[key]) else {
            continue;
        };
        let ms = if is_ms || raw >= 10_000_000_000 {
            raw
        } else {
            raw.saturating_mul(1000)
        };
        if ms > 0 && ms <= 9_007_199_254_740_991 {
            return Some(ms);
        }
    }
    None
}

fn is_sensitive_quote_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.contains("token")
        || lower.contains("secret")
        || lower.contains("cookie")
        || lower.contains("password")
        || lower.contains("authorization")
        || lower.contains("session")
        || lower == "raw"
        || lower == "html"
}

fn push_quote_field(fields: &mut Vec<ExternalQuoteField>, label: &str, value: &str) {
    if fields.len() >= 16 {
        return;
    }
    let Some(clean_label) = sanitize_single_line(label, 64) else {
        return;
    };
    let Some(clean_value) = sanitize_single_line(value, 256) else {
        return;
    };
    if fields.iter().any(|f| f.label == clean_label) {
        return;
    }
    fields.push(ExternalQuoteField {
        label: clean_label,
        value: clean_value,
    });
}

fn extract_quote_fields_from_value(val: &serde_json::Value, fields: &mut Vec<ExternalQuoteField>) {
    match val {
        serde_json::Value::Array(items) => {
            for item in items {
                let Some(obj) = item.as_object() else {
                    continue;
                };
                let label = json_string_or_number(obj, &["label", "title", "name", "key"], 64);
                let value = json_string_or_number(obj, &["value", "text", "display"], 256);
                if let (Some(l), Some(v)) = (label, value)
                    && !is_sensitive_quote_key(&l)
                {
                    push_quote_field(fields, &l, &v);
                }
            }
        }
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                if is_sensitive_quote_key(k) {
                    continue;
                }
                match v {
                    serde_json::Value::String(s) => push_quote_field(fields, k, s),
                    serde_json::Value::Number(n) => push_quote_field(fields, k, &n.to_string()),
                    serde_json::Value::Bool(b) => {
                        push_quote_field(fields, k, if *b { "true" } else { "false" })
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

fn populate_quote_summary_from_map(
    map: &serde_json::Map<String, serde_json::Value>,
    summary: &mut ExternalQuoteSummary,
) {
    if summary.display_name.is_none() {
        summary.display_name = json_string_or_number(
            map,
            &[
                "display_name",
                "file_name",
                "filename",
                "html_file_name",
                "title",
                "name",
                "item_name",
            ],
            256,
        );
    }
    if summary.size_bytes.is_none() {
        summary.size_bytes = json_u64(map, &["size_bytes", "file_size", "size", "bytes"]);
    }
    if summary.size_label.is_none() {
        summary.size_label = json_string_or_number(
            map,
            &[
                "size_label",
                "html_file_size",
                "size_text",
                "formatted_size",
                "file_size_text",
            ],
            64,
        );
    }
    if summary.cost.is_none() {
        summary.cost = json_string_or_number(
            map,
            &[
                "cost",
                "quota_cost",
                "consume",
                "consumed",
                "consume_cost",
                "price",
                "amount",
                "fee",
                "charge",
                "debit",
            ],
            65,
        )
        .filter(|s| s.len() <= 64);
    }
    if summary.rate.is_none() {
        summary.rate = json_string_or_number(
            map,
            &[
                "rate",
                "ratio",
                "multiplier",
                "factor",
                "cost_rate",
                "consume_rate",
            ],
            64,
        );
    }
    if summary.unit.is_none() {
        summary.unit =
            json_string_or_number(map, &["unit", "currency", "quota_unit", "cost_unit"], 32);
    }
    if summary.expires_at_ms.is_none() {
        summary.expires_at_ms = json_expiry_ms(map);
    }
    for key in ["fields", "display", "terms"] {
        if let Some(val) = map.get(key) {
            extract_quote_fields_from_value(val, &mut summary.fields);
        }
    }
}

// Preserve the wire spelling of decimal numbers for display. Let serde_json delimit
// strings (including escapes) and numbers, without ever parsing prices through f64.
// Only this display copy changes. All digests use the original material.
fn quote_display_json(mut bytes: &[u8]) -> Option<serde_json::Value> {
    use serde::de::IgnoredAny;
    serde_json::from_slice::<IgnoredAny>(bytes).ok()?;
    let mut display = Vec::with_capacity(bytes.len());
    while let Some(&first) = bytes.first() {
        if !matches!(first, b'"' | b'-' | b'0'..=b'9') {
            display.push(first);
            bytes = &bytes[1..];
            continue;
        }
        let mut tokens = serde_json::Deserializer::from_slice(bytes).into_iter::<IgnoredAny>();
        tokens.next()?.ok()?;
        let (token, rest) = bytes.split_at(tokens.byte_offset());
        if first == b'"' {
            display.extend_from_slice(token);
        } else {
            display.push(b'"');
            display.extend_from_slice(token);
            display.push(b'"');
        }
        bytes = rest;
    }
    serde_json::from_slice(&display).ok()
}

fn quote_decimal(text: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let mantissa = match text.split_once(['e', 'E']) {
        Some((m, e)) if e.parse::<i32>().is_ok() => m,
        Some(_) => return false,
        None => text,
    };
    match mantissa.split_once('.') {
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => digits(mantissa),
    }
}

fn extract_quote_summary(quote: &api::ExternalQuoteProposal) -> ExternalQuoteSummary {
    let (quote_digest, confirmation_digest) = try_from_with_anchor(
        |r: &OperationReceipt| r.quote.as_ref().expect("anchor type"),
        quote.clone(),
    )
    .ok()
    .map(|typed| {
        let qd = canonical_integration_digest(&typed).map(|d| encode_hex_digest(&d));
        let cd = canonical_integration_digest(&typed.confirmation).map(|d| encode_hex_digest(&d));
        (qd, cd)
    })
    .unwrap_or((None, None));

    let mut summary = ExternalQuoteSummary {
        quote_id: (!quote.quote_id.is_empty()).then(|| quote.quote_id.clone()),
        quote_digest,
        confirmation_digest,
        ..Default::default()
    };

    // Primary source of truth for paid consent preview is strictly `quote.confirmation`,
    // which is cryptographically bound by `confirmation_digest`.
    if let Some(bytes) = quote.confirmation.as_option().map(|m| m.value.as_slice())
        && !bytes.is_empty()
        && bytes.len() <= 32 * 1024
        && let Some(serde_json::Value::Object(mut map)) = quote_display_json(bytes)
    {
        if map.get("additional_confirmation").and_then(|v| v.as_bool()) == Some(true) {
            push_quote_field(&mut summary.fields, "additional_confirmation", "true");
        }
        if let Some(serde_json::Value::Object(fields)) = map.get("fields") {
            // Structured terms take precedence over descriptive metadata. Do not
            // echo private identifiers or duplicate the paid fields as raw rows.
            populate_quote_summary_from_map(fields, &mut summary);
            if let Some(minimum) = json_string_or_number(fields, &["min_fz"], 64) {
                push_quote_field(&mut summary.fields, "min_fz", &minimum);
            }
            map.remove("fields");
        }
        populate_quote_summary_from_map(&map, &mut summary);
        for nested_key in [
            "preview",
            "summary",
            "quote",
            "terms",
            "display",
            "cost_summary",
        ] {
            if let Some(serde_json::Value::Object(sub)) = map.get(nested_key) {
                populate_quote_summary_from_map(sub, &mut summary);
            }
        }
    }

    let has_digests = summary.quote_digest.is_some() && summary.confirmation_digest.is_some();
    summary.preview_complete = has_digests
        && summary.cost.as_deref().is_some_and(quote_decimal)
        && summary.display_name.is_some()
        && (summary.size_bytes.is_some() || summary.size_label.is_some())
        && summary.rate.is_some();
    summary
}

fn extract_external_error_message(receipt: &ExternalReceipt) -> Option<String> {
    if let Some(api::publication_job_record::Record::Full(job)) = receipt
        .publication
        .as_option()
        .and_then(|p| p.job.as_option())
        .and_then(|job| job.record.as_ref())
    {
        use api::PublicationJobState;
        if job.state.to_i32() == PublicationJobState::PUBLICATION_JOB_STATE_CANCELLED as i32 {
            return Some("publication_cancelled".into());
        }
        if job.state.to_i32() == PublicationJobState::PUBLICATION_JOB_STATE_FAILED as i32 {
            return Some("publication_failed".into());
        }
    }
    // The dispatch remains accepted even after inspection reports a failure.
    match receipt
        .observation
        .as_option()
        .and_then(|o| o.outcome.as_ref())
    {
        Some(external_inspection::Outcome::Rejected(_)) => {
            return Some("inspection_rejected".into());
        }
        Some(external_inspection::Outcome::Unknown(_)) => return Some("inspection_unknown".into()),
        _ => {}
    }
    if let Some(diag) = receipt.last_dispatch_diagnostic.as_option() {
        let label = match diag.reason.to_i32() {
            r if r == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_NEED_CONFIRM as i32 => {
                Some("need_confirm")
            }
            r if r == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_REJECTED as i32 => {
                Some("rejected")
            }
            r if r == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_CANCELLED as i32 => {
                Some("cancelled")
            }
            r if r == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_TRANSPORT as i32
                || r == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_TRANSPORT_SETUP as i32 =>
            {
                Some("transport_error")
            }
            r if r == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_INVALID_INPUT as i32
                || r == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_INVALID_JSON as i32 =>
            {
                Some("invalid_input")
            }
            r if r
                == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_AMBIGUOUS_RESPONSE as i32
                || r == ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_RECOVERED_FENCE as i32 =>
            {
                Some("ambiguous_dispatch_state")
            }
            r if r > 1 => Some("dispatch_failed"),
            _ => None,
        };
        if let Some(base) = label {
            return Some(match diag.http_status {
                Some(code) => format!("{base} (HTTP {code})"),
                None => base.to_owned(),
            });
        }
    }
    None
}

fn project_external_receipt(
    target_node_id: &str,
    fallback_provider: &str,
    receipt: &ExternalReceipt,
    override_target: Option<String>,
) -> ExternalOperationResult {
    let provider = receipt
        .binding
        .as_option()
        .and_then(|b| b.provider.as_option())
        .map(|p| p.provider_id.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback_provider.to_owned());
    let operation_id = receipt
        .operation
        .as_option()
        .map(|op| op.id.clone())
        .unwrap_or_default();
    let target = override_target.or_else(|| {
        receipt
            .operation
            .as_option()
            .and_then(|op| op.key.as_option())
            .map(|k| k.key.clone())
            .filter(|s| !s.is_empty())
    });
    let confirmation_id = receipt
        .consent
        .as_option()
        .map(|c| c.confirmation_id.clone())
        .filter(|s| !s.is_empty());
    let quote = receipt.quote.as_option().map(extract_quote_summary);
    let ready_digest = receipt
        .observation
        .as_option()
        .and_then(|obs| match &obs.outcome {
            Some(external_inspection::Outcome::Ready(ready_proto)) => try_from_with_anchor(
                |r: &OperationReceipt| &r.publication.as_ref().expect("anchor type").ready,
                (**ready_proto).clone(),
            )
            .ok()
            .and_then(|ready| canonical_integration_digest(&ready))
            .map(|d| encode_hex_digest(&d)),
            _ => None,
        });
    let (job_command_id, published_file_id) = match receipt.publication.as_option() {
        Some(pub_info) => {
            let job_id = pub_info
                .request
                .as_option()
                .and_then(|r| r.key.as_option())
                .map(|k| k.command_id.clone())
                .filter(|s| !s.is_empty());
            let work_id = pub_info
                .completed
                .as_option()
                .map(|c| c.root_item_id.clone())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    pub_info
                        .proof
                        .as_option()
                        .and_then(|p| p.item_id.clone())
                        .filter(|s| !s.is_empty())
                });
            (job_id, work_id)
        }
        None => (None, None),
    };
    ExternalOperationResult {
        target_node_id: target_node_id.to_owned(),
        provider,
        operation_id,
        command_id: receipt.command_id.clone(),
        revision: receipt.revision,
        state: project_external_state(receipt.state.to_i32()),
        target,
        confirmation_id,
        quote,
        ready_digest,
        published_file_id,
        job_command_id,
        error_message: extract_external_error_message(receipt),
        cancel_requested: receipt.cancel_requested,
        locally_drained: receipt.locally_drained,
    }
}

fn plugin_map(plugins: &[Plugin]) -> HashMap<String, String> {
    plugins
        .iter()
        .filter(|p| {
            !p.artifact.is_empty()
                && ["discover", "read"]
                    .iter()
                    .all(|cap| p.capabilities.iter().any(|c| c == cap))
        })
        .map(|p| (p.plugin_id.clone(), p.artifact.clone()))
        .collect()
}

fn project_plugins(plugins: &[Plugin], has_scheduler: bool) -> Vec<BridgePluginCapability> {
    plugins
        .iter()
        .map(|p| {
            let can_read = p.capabilities.iter().any(|c| c == "discover")
                && p.capabilities.iter().any(|c| c == "read");
            let is_site = p.plugin_id != "trove.browser" && can_read;
            BridgePluginCapability {
                plugin_id: p.plugin_id.clone(),
                supports_capture: can_read,
                supports_subscription: is_site && has_scheduler,
                supports_initial_window: is_site && has_scheduler,
                supports_tags: is_site && has_scheduler,
                supports_partial_selection: can_read,
                route_ready: None,
                route_unavailable_reason: None,
                can_schedule: None,
            }
        })
        .collect()
}

fn project_routes(routes: Option<&RouteList>) -> (Vec<String>, Option<String>) {
    let Some(list) = routes else {
        return (Vec::new(), None);
    };
    let mut modes = Vec::new();
    for pool in &list.pools {
        modes.push(format!("pool:{}", pool.id));
    }
    if list.direct_enabled {
        modes.push("direct".into());
    }
    for node in &list.nodes {
        if node.enabled {
            modes.push(format!("node:{}", node.id));
        }
    }
    let default = modes.first().cloned();
    (modes, default)
}

fn route_choice_from_mode(mode: Option<&str>, fallback: &RouteChoice) -> RouteChoice {
    match mode {
        Some("direct") => RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        },
        Some(rest) if rest.starts_with("pool:") => RouteChoice {
            selection: Some(route_choice::Selection::Pool(
                rest["pool:".len()..].to_owned(),
            )),
            ..Default::default()
        },
        Some(rest) if rest.starts_with("node:") => RouteChoice {
            selection: Some(route_choice::Selection::Node(
                rest["node:".len()..].to_owned(),
            )),
            ..Default::default()
        },
        _ => fallback.clone(),
    }
}

struct PolledRemote {
    online: bool,
    plugins: Vec<Plugin>,
    routes: Option<RouteList>,
    capabilities: Option<SubscriptionCapabilities>,
    accounts: Vec<BridgeReadyAccount>,
    jobs: Vec<live_jobs::SnapshotJob>,
}

impl PolledRemote {
    fn offline() -> Self {
        Self {
            online: false,
            plugins: Vec::new(),
            routes: None,
            capabilities: None,
            accounts: Vec::new(),
            jobs: Vec::new(),
        }
    }
}

fn project_subscription_capabilities(
    raw_plugins: &[Plugin],
    caps: &SubscriptionCapabilities,
) -> (Vec<BridgePluginCapability>, Vec<BridgeReadyAccount>) {
    let by_provider: HashMap<&str, &ProviderSchedulingCapability> = caps
        .providers
        .iter()
        .map(|cap| (cap.provider_id.as_str(), cap))
        .collect();
    let mut plugins = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for p in raw_plugins {
        seen.insert(p.plugin_id.clone());
        let can_read = p.capabilities.iter().any(|c| c == "discover")
            && p.capabilities.iter().any(|c| c == "read");
        if let Some(cap) = by_provider.get(p.plugin_id.as_str()) {
            let is_site = p.plugin_id != "trove.browser" && cap.plugin_registered;
            plugins.push(BridgePluginCapability {
                plugin_id: p.plugin_id.clone(),
                supports_capture: can_read,
                supports_subscription: is_site,
                supports_initial_window: is_site,
                supports_tags: is_site,
                supports_partial_selection: can_read,
                route_ready: Some(cap.route_ready),
                route_unavailable_reason: cap.route_unavailable_reason.clone(),
                can_schedule: Some(cap.can_schedule),
            });
        } else {
            let is_site = p.plugin_id != "trove.browser" && can_read;
            plugins.push(BridgePluginCapability {
                plugin_id: p.plugin_id.clone(),
                supports_capture: can_read,
                supports_subscription: is_site && caps.scheduler_running,
                supports_initial_window: is_site && caps.scheduler_running,
                supports_tags: is_site && caps.scheduler_running,
                supports_partial_selection: can_read,
                route_ready: None,
                route_unavailable_reason: None,
                can_schedule: None,
            });
        }
    }
    // Include any provider reported by GetSubscriptionCapabilities even if absent from list_plugins.
    for cap in &caps.providers {
        if seen.insert(cap.provider_id.clone()) {
            let is_site = cap.provider_id != "trove.browser" && cap.plugin_registered;
            plugins.push(BridgePluginCapability {
                plugin_id: cap.provider_id.clone(),
                supports_capture: cap.plugin_registered,
                supports_subscription: is_site,
                supports_initial_window: is_site,
                supports_tags: is_site,
                supports_partial_selection: cap.plugin_registered,
                route_ready: Some(cap.route_ready),
                route_unavailable_reason: cap.route_unavailable_reason.clone(),
                can_schedule: Some(cap.can_schedule),
            });
        }
    }

    let mut accounts = Vec::new();
    let mut seen_accounts = std::collections::HashSet::new();
    for cap in &caps.providers {
        for acc in &cap.accounts {
            if seen_accounts.insert(acc.account_id.clone()) {
                accounts.push(BridgeReadyAccount {
                    account_id: acc.account_id.clone(),
                    provider: acc.provider.clone(),
                    label: acc.label.clone(),
                    remote_id: acc.remote_id.clone(),
                    ready: acc.credential_ready,
                    enabled: acc.enabled,
                    credential_phase: Some(format!("{:?}", acc.credential_phase).to_lowercase()),
                });
            }
        }
    }
    (plugins, accounts)
}

fn to_core_tag_mode(mode: TagMatchMode) -> IncludeTagMode {
    match mode {
        TagMatchMode::All => IncludeTagMode::All,
        TagMatchMode::Any => IncludeTagMode::Any,
    }
}

fn from_core_tag_mode(mode: Option<IncludeTagMode>) -> TagMatchMode {
    match mode {
        Some(IncludeTagMode::Any) => TagMatchMode::Any,
        None | Some(IncludeTagMode::All) => TagMatchMode::All,
    }
}

fn to_core_initial_window(window: &InitialWindow) -> SubscriptionInitialWindow {
    match window {
        InitialWindow::CurrentMonth => SubscriptionInitialWindow::CurrentMonth,
        InitialWindow::CurrentYear => SubscriptionInitialWindow::CurrentYear,
        InitialWindow::All => SubscriptionInitialWindow::All,
        InitialWindow::HeadOnly => SubscriptionInitialWindow::HeadOnly,
        InitialWindow::Since(ts) => SubscriptionInitialWindow::Since(ts.clone()),
    }
}

fn from_core_initial_window(window: &SubscriptionInitialWindow) -> InitialWindow {
    match window {
        SubscriptionInitialWindow::CurrentMonth => InitialWindow::CurrentMonth,
        SubscriptionInitialWindow::CurrentYear => InitialWindow::CurrentYear,
        SubscriptionInitialWindow::All => InitialWindow::All,
        SubscriptionInitialWindow::HeadOnly => InitialWindow::HeadOnly,
        SubscriptionInitialWindow::Since(ts) => InitialWindow::Since(ts.clone()),
    }
}

fn to_core_video_quality(value: &str) -> std::result::Result<SubscriptionVideoQuality, ()> {
    match value {
        "all" => Ok(SubscriptionVideoQuality::All),
        "best" => Ok(SubscriptionVideoQuality::Best),
        _ => Err(()),
    }
}

fn from_core_video_quality(value: SubscriptionVideoQuality) -> String {
    match value {
        SubscriptionVideoQuality::All => "all".into(),
        SubscriptionVideoQuality::Best => "best".into(),
    }
}

fn creator_external_id(provider: &str, canonical_creator_id: &str) -> ExternalId {
    let default_ns = provider.strip_prefix("trove.").unwrap_or(provider);
    let (namespace, value) = match canonical_creator_id.split_once(':') {
        Some((ns, val)) if !ns.is_empty() && !val.is_empty() => (ns.to_owned(), val.to_owned()),
        _ => (default_ns.to_owned(), canonical_creator_id.to_owned()),
    };
    ExternalId { namespace, value }
}

#[allow(clippy::too_many_arguments)]
fn build_subscription_draft(
    target_node_id: &str,
    provider: &str,
    canonical_creator_id: &str,
    display_name: Option<&str>,
    account_id: Option<&str>,
    parent_item_id: Option<String>,
    initial_window: &InitialWindow,
    include_tags: Vec<String>,
    include_tag_mode: TagMatchMode,
    video_quality: Option<&str>,
) -> std::result::Result<SubscriptionDraft, ()> {
    let external_id = creator_external_id(provider, canonical_creator_id);
    let parsed_vq = match video_quality {
        Some(vq) => Some(to_core_video_quality(vq)?),
        None => None,
    };
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: display_name.unwrap_or(canonical_creator_id).to_owned(),
        external_id,
        source_provider: provider.to_owned(),
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            filters: SubscriptionFilters {
                include_tag_mode: (!include_tags.is_empty())
                    .then(|| to_core_tag_mode(include_tag_mode)),
                include_tags,
                video_quality: parsed_vq,
                ..Default::default()
            },
            route_policy: SubscriptionRoute::Inherit,
            execution_node_id: target_node_id.to_owned(),
            parent_item_id,
            account_ref: account_id.map(str::to_owned),
            initial_window: Some(to_core_initial_window(initial_window)),
        },
    };
    draft.validate().map_err(|_| ())?;
    Ok(draft)
}

fn project_subscription_entry(
    node_id: &str,
    entry: &api::SubscriptionEntry,
) -> Option<BridgeSubscriptionEntry> {
    let draft: SubscriptionDraft = serde_json::from_slice(&entry.draft_json).ok()?;
    let subscription_id = entry
        .key
        .as_option()
        .map(|k| k.item_id.clone())
        .filter(|s| !s.is_empty());
    let revision = (entry.revision > 0).then(|| entry.revision.to_string());
    Some(BridgeSubscriptionEntry {
        status: if draft.config.enabled {
            SubscriptionState::Active
        } else {
            SubscriptionState::Paused
        },
        node_id: node_id.to_owned(),
        subscription_id,
        revision,
        account_id: draft.config.account_ref,
        include_tags: draft.config.filters.include_tags,
        include_tag_mode: from_core_tag_mode(draft.config.filters.include_tag_mode),
        initial_window: draft
            .config
            .initial_window
            .as_ref()
            .map(from_core_initial_window),
        video_quality: draft
            .config
            .filters
            .video_quality
            .map(from_core_video_quality),
        last_run_state: None,
        last_run_at_ms: None,
    })
}

fn match_subscription_entry(
    node_id: &str,
    provider: &str,
    canonical_creator_id: &str,
    entry: &api::SubscriptionEntry,
) -> Option<BridgeSubscriptionEntry> {
    let draft: SubscriptionDraft = serde_json::from_slice(&entry.draft_json).ok()?;
    if draft.source_provider != provider {
        return None;
    }
    let expected = creator_external_id(provider, canonical_creator_id);
    let key = draft.external_id.key().ok()?;
    if draft.external_id != expected
        && key != canonical_creator_id
        && draft.external_id.value != canonical_creator_id
    {
        return None;
    }
    project_subscription_entry(node_id, entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn write_frame<W: tokio::io::AsyncWrite + Unpin>(w: &mut W, value: &serde_json::Value) {
        let bytes = serde_json::to_vec(value).unwrap();
        w.write_all(&(bytes.len() as u32).to_ne_bytes())
            .await
            .unwrap();
        w.write_all(&bytes).await.unwrap();
        w.flush().await.unwrap();
    }

    async fn read_frame<R: tokio::io::AsyncRead + Unpin>(r: &mut R) -> serde_json::Value {
        let mut len_buf = [0_u8; 4];
        r.read_exact(&mut len_buf).await.unwrap();
        let len = u32::from_ne_bytes(len_buf) as usize;
        let mut body = vec![0_u8; len];
        r.read_exact(&mut body).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn production_native_bridge_publishes_live_host_node_serves_dedup_and_drains_cleanly() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let native_dir = dir.path().join("native");
        std::fs::create_dir(&native_dir).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&native_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

        let origin = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let browser_id = uuid::Uuid::now_v7().to_string();
        let (mut browser_read, host_write) = tokio::io::duplex(64 * 1024);
        let (host_read, mut browser_write) = tokio::io::duplex(64 * 1024);
        let native_cfg = native::Config {
            directory: native_dir.clone(),
            extension_origin: origin.into(),
        };
        let native_host =
            tokio::spawn(async move { native::run_host(native_cfg, host_read, host_write).await });

        write_frame(
            &mut browser_write,
            &serde_json::json!({ "version": 1, "type": "hello", "browser_id": browser_id }),
        )
        .await;
        // Consume initial unavailable credential_status frame.
        let _initial = read_frame(&mut browser_read).await;

        let sock = native_dir.join(format!("{browser_id}.sock"));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !sock.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let host = TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("library"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        host.management()
            .enable_route(api::RouteEnable {
                node_id: "direct".into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();

        let bridge = host
            .enable_native_browser_bridge(NativeBridgeConfig {
                native_dir: native_dir.clone(),
                extension_origin: origin.into(),
                browser_id: Some(browser_id.clone()),
                local_label: "Local Test Mac".into(),
                local_destination: Destination {
                    workspace_id: "ws-local".into(),
                    parent_item_id: None,
                    route: RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    },
                    max_file_bytes: 1024 * 1024,
                },
                remotes: Vec::new(),
                poll_interval: None,
            })
            .unwrap();

        // Live state frame pushed by TroveHost!
        let state_frame = read_frame(&mut browser_read).await;
        assert_eq!(state_frame["type"], "bridge_state");
        let local_node_id = state_frame["state"]["nodes"][0]["node_id"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(state_frame["state"]["nodes"][0]["label"], "Local Test Mac");
        assert_eq!(state_frame["state"]["nodes"][0]["route_modes"][0], "direct");

        // Give the sibling controller UDS attach a brief moment to register.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Live CheckCatalogDedup RPC handled by TroveHost's real ManagementStore!
        let req_id = uuid::Uuid::now_v7().to_string();
        write_frame(
            &mut browser_write,
            &serde_json::json!({
                "version": 1,
                "type": "bridge_request",
                "request_id": req_id,
                "action": {
                    "kind": "check_catalog_dedup",
                    "target_node_id": local_node_id,
                    "provider": "trove.browser",
                    "work_external_ids": ["work:missing"],
                    "media_external_ids": ["media:missing"]
                }
            }),
        )
        .await;
        let resp = read_frame(&mut browser_read).await;
        assert_eq!(resp["type"], "bridge_response");
        assert_eq!(resp["request_id"], req_id);
        assert_eq!(resp["result"]["type"], "catalog_dedup");
        assert_eq!(
            resp["result"]["dedup"]["existing_work_ids"],
            serde_json::json!([])
        );

        bridge.close().await.unwrap();
        host.close().await.unwrap();
        drop(browser_write);
        drop(browser_read);
        native_host.await.unwrap().unwrap();
    }

    #[test]
    fn w2s_subscription_capabilities_and_draft_revision_roundtrip_align_exactly() {
        let caps = SubscriptionCapabilities {
            node_id: "nas-remote-1".into(),
            scheduler_running: true,
            scheduled_workspace_id: Some("ws-main".into()),
            providers: vec![ProviderSchedulingCapability {
                provider_id: "trove.site-alpha".into(),
                plugin_registered: true,
                artifact: "site-alpha-v1".into(),
                route_ready: true,
                route_unavailable_reason: None,
                accounts: vec![api::SchedulingAccountStatus {
                    account_id: uuid::Uuid::now_v7().to_string(),
                    provider: "trove.site-alpha".into(),
                    remote_id: "uid-1".into(),
                    label: "Main".into(),
                    enabled: true,
                    credential_ready: true,
                    credential_phase: api::CredentialPhase::Ready.into(),
                    ..Default::default()
                }],
                ready_account_count: 1,
                can_schedule: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        let (plugins, accounts) = project_subscription_capabilities(&[], &caps);
        assert_eq!(plugins.len(), 1);
        assert_eq!(plugins[0].route_ready, Some(true));
        assert_eq!(plugins[0].can_schedule, Some(true));
        assert_eq!(accounts.len(), 1);
        assert!(accounts[0].ready && accounts[0].enabled);

        let acc_id = accounts[0].account_id.clone();
        let draft = build_subscription_draft(
            "nas-remote-1",
            "trove.site-alpha",
            "site-alpha:creator-42",
            Some("Creator 42"),
            Some(&acc_id),
            None,
            &InitialWindow::Since("2026-01-01T00:00:00Z".into()),
            vec!["tag-a".into()],
            TagMatchMode::Any,
            Some("best"),
        )
        .unwrap();
        let entry = api::SubscriptionEntry {
            key: Some(SubscriptionKey {
                workspace_id: "ws-main".into(),
                item_id: "sub-item-1".into(),
                ..Default::default()
            })
            .into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            revision: 42_000_001,
            ..Default::default()
        };
        let matched = match_subscription_entry(
            "nas-remote-1",
            "trove.site-alpha",
            "site-alpha:creator-42",
            &entry,
        )
        .unwrap();
        assert_eq!(matched.subscription_id.as_deref(), Some("sub-item-1"));
        assert_eq!(matched.revision.as_deref(), Some("42000001"));
        assert_eq!(
            matched.initial_window,
            Some(InitialWindow::Since("2026-01-01T00:00:00Z".into()))
        );
        assert_eq!(matched.video_quality.as_deref(), Some("best"));
        assert_eq!(matched.include_tag_mode, TagMatchMode::Any);
    }

    #[test]
    fn external_operation_quote_preserves_decimal_spelling_and_escaped_names() {
        let display = quote_display_json(
            br#"{"fields":{"html_file_name":"part \"123\".zip","consume":1.234500E-42,"rate":"0.0010"}}"#,
        )
        .unwrap();
        assert_eq!(display["fields"]["html_file_name"], r#"part "123".zip"#);
        assert_eq!(display["fields"]["consume"], "1.234500E-42");
        assert_eq!(display["fields"]["rate"], "0.0010");
        assert!(quote_decimal("1.234500E-42"));
        assert!(quote_decimal("0.00"));
        assert!(!quote_decimal("unknown"));
        assert!(!quote_decimal("-5"));
        assert!(quote_display_json(br#"{"consume":01}"#).is_none());
    }

    #[test]
    fn external_operation_receipt_projection_distinguishes_inspection_and_publication_failures() {
        let mut receipt = ExternalReceipt {
            state: ExternalState::EXTERNAL_STATE_ACCEPTED.into(),
            ..Default::default()
        };
        for (outcome, expected) in [
            (
                external_inspection::Outcome::Pending(Default::default()),
                None,
            ),
            (
                external_inspection::Outcome::Rejected(Default::default()),
                Some("inspection_rejected"),
            ),
            (
                external_inspection::Outcome::Unknown(Default::default()),
                Some("inspection_unknown"),
            ),
        ] {
            receipt.observation = Some(api::ExternalInspection {
                outcome: Some(outcome),
                ..Default::default()
            })
            .into();
            let result = project_external_receipt("node", "relay", &receipt, None);
            assert_eq!(result.error_message.as_deref(), expected);
            assert!(result.ready_digest.is_none());
        }
        receipt.observation = Default::default();
        receipt.publication = Some(api::ExternalPublication {
            request: Some(api::PublicationSubmitJob {
                key: Some(api::PublicationJobKey {
                    command_id: "original-job".into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            job: Some(api::PublicationJobRecord {
                record: Some(api::publication_job_record::Record::Full(Box::new(
                    api::PublicationSnapshot {
                        state: api::PublicationJobState::PUBLICATION_JOB_STATE_FAILED.into(),
                        ..Default::default()
                    },
                ))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .into();
        let result = project_external_receipt("node", "relay", &receipt, None);
        assert_eq!(result.job_command_id.as_deref(), Some("original-job"));
        assert_eq!(result.error_message.as_deref(), Some("publication_failed"));
        assert!(result.published_file_id.is_none());
    }

    #[test]
    fn external_operation_receipt_projection_sanitizes_quote_summary_ready_digest_publication_and_diagnostics()
     {
        let op_id = uuid::Uuid::now_v7().to_string();
        let cmd_id = uuid::Uuid::now_v7().to_string();
        let quote_id = uuid::Uuid::now_v7().to_string();
        let conf_id = uuid::Uuid::now_v7().to_string();
        let fmt = IntegrationFormat {
            name: "relay.v1".into(),
            version: 1,
            ..Default::default()
        };
        let scope = IntegrationDigest {
            value: vec![7_u8; 32],
            ..Default::default()
        };
        let quote_confirm_bytes = serde_json::to_vec(&serde_json::json!({
            "display_name": "archive\npackage\t01.zip",
            "size_bytes": 52_428_800,
            "cost": 50,
            "rate": "1.0x",
            "unit": "MB",
            "expires_at": 1_900_000_000,
            "secret_cookie": "should-never-appear"
        }))
        .unwrap();
        let quote_confirm_digest = *blake3::hash(&quote_confirm_bytes).as_bytes();
        let obs_bytes = b"{\"ready\":true}".to_vec();
        let obs_digest = *blake3::hash(&obs_bytes).as_bytes();

        let receipt = ExternalReceipt {
            command_id: cmd_id.clone(),
            operation: Some(ExternalOperationRef {
                id: op_id.clone(),
                key: Some(IntegrationReference {
                    format: Some(fmt.clone()).into(),
                    key: "relay:target:1".into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            binding: Some(IntegrationBinding {
                provider: Some(IntegrationProvider {
                    provider_id: "trove.relay-provider".into(),
                    artifact: "relay-v1".into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            revision: 4,
            state: ExternalState::EXTERNAL_STATE_ACCEPTED.into(),
            quote: Some(api::ExternalQuoteProposal {
                quote_id: quote_id.clone(),
                confirmation: Some(IntegrationMaterial {
                    format: Some(fmt.clone()).into(),
                    scope: Some(scope.clone()).into(),
                    length: quote_confirm_bytes.len() as u32,
                    digest: Some(IntegrationDigest {
                        value: quote_confirm_digest.to_vec(),
                        ..Default::default()
                    })
                    .into(),
                    value: quote_confirm_bytes,
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            consent: Some(ExternalConsent {
                confirmation_id: conf_id.clone(),
                ..Default::default()
            })
            .into(),
            observation: Some(api::ExternalInspection {
                outcome: Some(external_inspection::Outcome::Ready(Box::new(
                    api::ExternalReadyVersion {
                        reference: Some(IntegrationReference {
                            format: Some(fmt.clone()).into(),
                            key: "remote:ref:1".into(),
                            ..Default::default()
                        })
                        .into(),
                        target: Some(api::IntegrationTarget {
                            id: "remote:file:1".into(),
                            display_name: "archive-package-01.zip".into(),
                            version: "v1".into(),
                            directory: false,
                            size: Some(52_428_800),
                            ..Default::default()
                        })
                        .into(),
                        observation: Some(IntegrationMaterial {
                            format: Some(fmt).into(),
                            scope: Some(scope).into(),
                            length: obs_bytes.len() as u32,
                            digest: Some(IntegrationDigest {
                                value: obs_digest.to_vec(),
                                ..Default::default()
                            })
                            .into(),
                            value: obs_bytes,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    },
                ))),
                ..Default::default()
            })
            .into(),
            publication: Some(api::ExternalPublication {
                request: Some(api::PublicationSubmitJob {
                    key: Some(api::PublicationJobKey {
                        namespace: "trove".into(),
                        command_id: "pub-job-1".into(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                completed: Some(api::PublicationCompleted {
                    root_item_id: "item-work-42".into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            last_dispatch_diagnostic: Some(api::ExternalDispatchDiagnostic {
                state: ExternalState::EXTERNAL_STATE_REJECTED.into(),
                reason: ExternalDispatchReason::EXTERNAL_DISPATCH_REASON_REJECTED.into(),
                http_status: Some(403),
                ..Default::default()
            })
            .into(),
            cancel_requested: false,
            locally_drained: true,
            ..Default::default()
        };

        let projected =
            project_external_receipt("nas-remote-1", "fallback.provider", &receipt, None);
        assert_eq!(projected.target_node_id, "nas-remote-1");
        assert_eq!(projected.provider, "trove.relay-provider");
        assert_eq!(projected.operation_id, op_id);
        assert_eq!(projected.command_id, cmd_id);
        assert_eq!(projected.revision, 4);
        assert_eq!(projected.state, ExternalOperationState::Accepted);
        assert_eq!(projected.confirmation_id.as_deref(), Some(conf_id.as_str()));
        let quote = projected.quote.expect("quote summary");
        assert_eq!(quote.quote_id.as_deref(), Some(quote_id.as_str()));
        assert_eq!(
            quote.display_name.as_deref(),
            Some("archive package 01.zip")
        );
        assert_eq!(quote.size_bytes, Some(52_428_800));
        assert_eq!(quote.cost.as_deref(), Some("50"));
        assert_eq!(quote.rate.as_deref(), Some("1.0x"));
        assert_eq!(quote.unit.as_deref(), Some("MB"));
        assert_eq!(quote.expires_at_ms, Some(1_900_000_000_000));
        assert_eq!(projected.ready_digest.as_deref().map(str::len), Some(64));
        assert_eq!(projected.published_file_id.as_deref(), Some("item-work-42"));
        assert_eq!(projected.job_command_id.as_deref(), Some("pub-job-1"));
        assert_eq!(
            projected.error_message.as_deref(),
            Some("rejected (HTTP 403)")
        );
    }

    #[tokio::test]
    async fn local_and_remote_external_operation_bridge_dispatch_validate_and_roundtrip() {
        use buffa::Message;
        use http_body_util::BodyExt;
        use hyper::{Request, Response, body::Incoming, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::{collections::BTreeMap, convert::Infallible, ops::Bound, sync::Mutex};

        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let host = TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("library"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();

        // Spin up an in-process TLS HTTP/2 Connect server mocking a paired remote node's ManagementService.
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert_pem = cert.cert.pem();
        let key_der = rustls_pki_types_private_key(cert.signing_key.serialize_der());
        let cert_der = cert.cert.der().clone();
        #[allow(deprecated)]
        let crypto_provider = tokio_rustls::rustls::crypto::ring::default_provider();
        let mut tls_cfg =
            tokio_rustls::rustls::ServerConfig::builder_with_provider(Arc::new(crypto_provider))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert_der], key_der)
                .unwrap();
        tls_cfg.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let remote_acc_id = uuid::Uuid::now_v7().to_string();
        let remote_acc_page2_id = uuid::Uuid::now_v7().to_string();
        let origin_acc_id = uuid::Uuid::now_v7().to_string();
        let remote_source_id = uuid::Uuid::now_v7().to_string();
        let origin_source_id = uuid::Uuid::now_v7().to_string();
        let published_source_id = uuid::Uuid::now_v7().to_string();
        let registered_only_source_id = uuid::Uuid::now_v7().to_string();
        let published_job_cmd = uuid::Uuid::now_v7().to_string();
        let server_state = Arc::new(Mutex::new(BTreeMap::<String, ExternalReceipt>::new()));
        let recorded_calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let fail_cred_lookup = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_dispatch_unavailable = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let session_user = Arc::new(Mutex::new(Some("relay-user-1")));
        let return_incomplete_quote = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let srv_state = server_state.clone();
        let srv_calls = recorded_calls.clone();
        let srv_acc_id = remote_acc_id.clone();
        let srv_acc_p2_id = remote_acc_page2_id.clone();
        let srv_origin_acc_id = origin_acc_id.clone();
        let srv_src_id = remote_source_id.clone();
        let srv_origin_src_id = origin_source_id.clone();
        let srv_pub_src_id = published_source_id.clone();
        let srv_reg_src_id = registered_only_source_id.clone();
        let srv_pub_job_cmd = published_job_cmd.clone();
        let srv_fail_cred = fail_cred_lookup.clone();
        let srv_fail_dispatch = fail_dispatch_unavailable.clone();
        let srv_session_user = session_user.clone();
        let srv_incomplete_quote = return_incomplete_quote.clone();
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let state = srv_state.clone();
                let calls = srv_calls.clone();
                let acc_id = srv_acc_id.clone();
                let acc_p2_id = srv_acc_p2_id.clone();
                let origin_acc_id = srv_origin_acc_id.clone();
                let src_id = srv_src_id.clone();
                let origin_src_id = srv_origin_src_id.clone();
                let pub_src_id = srv_pub_src_id.clone();
                let reg_src_id = srv_reg_src_id.clone();
                let pub_job_cmd = srv_pub_job_cmd.clone();
                let fail_cred = srv_fail_cred.clone();
                let fail_dispatch = srv_fail_dispatch.clone();
                let session_user = srv_session_user.clone();
                let incomplete_quote = srv_incomplete_quote.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let state = state.clone();
                        let calls = calls.clone();
                        let acc_id = acc_id.clone();
                        let acc_p2_id = acc_p2_id.clone();
                        let origin_acc_id = origin_acc_id.clone();
                        let src_id = src_id.clone();
                        let origin_src_id = origin_src_id.clone();
                        let pub_src_id = pub_src_id.clone();
                        let reg_src_id = reg_src_id.clone();
                        let pub_job_cmd = pub_job_cmd.clone();
                        let fail_cred = fail_cred.clone();
                        let fail_dispatch = fail_dispatch.clone();
                        let session_user = session_user.clone();
                        let incomplete_quote = incomplete_quote.clone();
                        async move {
                            let path = req.uri().path().to_owned();
                            calls.lock().unwrap().push(path.clone());
                            let raw = req.into_body().collect().await.unwrap().to_bytes();
                            let err_resp = |status: u16, code: &str, msg: &str| {
                                Response::builder()
                                    .status(status)
                                    .header("content-type", "application/json")
                                    .body(connectrpc::ConnectRpcBody::Full(
                                        bytes::Bytes::from(
                                            serde_json::to_vec(&serde_json::json!({
                                                "code": code,
                                                "message": msg,
                                            }))
                                            .unwrap(),
                                        )
                                        .into(),
                                    ))
                                    .unwrap()
                            };
                            let reply_bytes = match path.as_str() {
                                "/trove.management.v1.ManagementService/ListRoutes" => {
                                    RouteList::default().encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/GetSubscriptionCapabilities" => {
                                    SubscriptionCapabilities::default().encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/ListPlugins" => {
                                    api::Plugins {
                                        plugins: vec![
                                            Plugin {
                                                plugin_id: "trove.relay-provider".into(),
                                                artifact: "relay-v1".into(),
                                                capabilities: vec![
                                                    "discover".into(),
                                                    "action".into(),
                                                ],
                                                ..Default::default()
                                            },
                                            Plugin {
                                                plugin_id: "trove.site-a".into(),
                                                artifact: "site-a-v1".into(),
                                                capabilities: vec!["discover".into()],
                                                ..Default::default()
                                            },
                                        ],
                                        ..Default::default()
                                    }
                                    .encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/List" => {
                                    let page = Page::decode_from_slice(&raw).unwrap();
                                    if page.kind == "account" && page.provider == "trove.site-a" {
                                        api::Records {
                                            records: vec![Record {
                                                revision: 1,
                                                value: Some(record::Value::Account(Box::new(
                                                    api::Account {
                                                        id: origin_acc_id,
                                                        provider: "trove.site-a".into(),
                                                        remote_id: "site-a-user-1".into(),
                                                        label: "Origin Account".into(),
                                                        enabled: true,
                                                        ..Default::default()
                                                    },
                                                ))),
                                                ..Default::default()
                                            }],
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    } else if page.kind == "account" && page.after.is_empty() {
                                        // Page 1 returns an account with NO ready credential + cursor to page 2!
                                        api::Records {
                                            records: vec![Record {
                                                revision: 1,
                                                value: Some(record::Value::Account(Box::new(
                                                    api::Account {
                                                        id: acc_p2_id.clone(),
                                                        provider: "trove.relay-provider".into(),
                                                        remote_id: "relay-unready".into(),
                                                        label: "Unready Account".into(),
                                                        enabled: true,
                                                        ..Default::default()
                                                    },
                                                ))),
                                                ..Default::default()
                                            }],
                                            next: acc_p2_id,
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    } else {
                                        // Page 2 returns the ready relay account!
                                        api::Records {
                                            records: vec![Record {
                                                revision: 2,
                                                value: Some(record::Value::Account(Box::new(
                                                    api::Account {
                                                        id: acc_id,
                                                        provider: "trove.relay-provider".into(),
                                                        remote_id: "relay-user-1".into(),
                                                        label: "Relay Account".into(),
                                                        enabled: true,
                                                        ..Default::default()
                                                    },
                                                ))),
                                                ..Default::default()
                                            }],
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    }
                                }
                                "/trove.management.v1.ManagementService/CredentialState" => {
                                    let req_key = AccountKey::decode_from_slice(&raw).unwrap();
                                    if fail_cred.load(std::sync::atomic::Ordering::SeqCst)
                                        && req_key.account_id == acc_p2_id
                                    {
                                        return Ok::<_, Infallible>(err_resp(
                                            503,
                                            "unavailable",
                                            "credential store busy",
                                        ));
                                    }
                                    if req_key.account_id == acc_p2_id {
                                        api::CredentialStatus {
                                            present: false,
                                            revision: 0,
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    } else {
                                        api::CredentialStatus {
                                            present: true,
                                            revision: 3,
                                            phase: api::CredentialPhase::CREDENTIAL_PHASE_READY
                                                .into(),
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    }
                                }
                                "/trove.management.v1.ManagementService/LookupRemote" => {
                                    let key = RemoteKey::decode_from_slice(&raw).unwrap();
                                    if key.remote_id == "relay:target:missing" {
                                        return Ok::<_, Infallible>(err_resp(
                                            404,
                                            "not_found",
                                            "source not found",
                                        ));
                                    }
                                    let (sid, prov) = match key.remote_id.as_str() {
                                        "work:origin:99" => {
                                            (origin_src_id, "trove.site-a".to_owned())
                                        }
                                        "work:published:1" => (pub_src_id, key.provider.clone()),
                                        "work:registered:2" => (reg_src_id, key.provider.clone()),
                                        "relay:target:99" => (src_id, key.provider.clone()),
                                        _ => {
                                            return Ok::<_, Infallible>(err_resp(
                                                404,
                                                "not_found",
                                                "source not found",
                                            ));
                                        }
                                    };
                                    Record {
                                        revision: 1,
                                        value: Some(record::Value::Source(Box::new(Source {
                                            id: sid,
                                            workspace_id: "ws-remote".into(),
                                            provider: prov,
                                            remote_id: key.remote_id,
                                            entry_name: "bundle.zip".into(),
                                            label: "Relay".into(),
                                            enabled: true,
                                            execution_node_id: "nas-remote-1".into(),
                                            ..Default::default()
                                        }))),
                                        ..Default::default()
                                    }
                                    .encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/InspectSession" => {
                                    let req_msg = SessionInspect::decode_from_slice(&raw).unwrap();
                                    let inspect =
                                        InspectSession::try_from(req_msg.clone()).unwrap();
                                    let exec = req_msg.execution.as_option().unwrap();
                                    let binding = exec.binding.as_option().unwrap();
                                    let execution = &inspect.request.execution;
                                    if execution.binding.identity_format.name != "relay.identity.v1"
                                        || execution.binding.state_format.name != "relay.state.v1"
                                        || execution.source.format != execution.binding.state_format
                                        || execution.selection.format.name != "site-a.selection.v1"
                                    {
                                        return Ok::<_, Infallible>(err_resp(
                                            400,
                                            "invalid_argument",
                                            "unsupported executor format",
                                        ));
                                    }
                                    assert_eq!(execution.binding.capability_version, 1);
                                    assert_eq!(execution.binding.account.id.to_string(), acc_id);
                                    assert_eq!(execution.binding.source.id.to_string(), src_id);
                                    assert_eq!(execution.source.bytes, b"relay:target:99");
                                    assert_eq!(
                                        execution.selection.bytes,
                                        br#"{"quality":"original","raw":true}"#
                                    );
                                    let scope = exec
                                        .source
                                        .as_option()
                                        .unwrap()
                                        .scope
                                        .as_option()
                                        .unwrap()
                                        .clone();
                                    let authenticated_user = *session_user.lock().unwrap();
                                    if let Some(user) = authenticated_user {
                                        let facts_bytes = b"{\"ok\":true}".to_vec();
                                        let acc_ref = IntegrationReference {
                                            format: Some(IntegrationFormat {
                                                name: "relay.account.v1".into(),
                                                version: 1,
                                                ..Default::default()
                                            })
                                            .into(),
                                            key: user.into(),
                                            ..Default::default()
                                        };
                                        api::SessionReceipt {
                                            response: Some(api::SessionInspection {
                                                binding_digest: Some(scope.clone()).into(),
                                                observation: Some(
                                                    api::session_inspection::Observation::Authenticated(
                                                        Box::new(api::SessionAuthenticated {
                                                            remote_account: Some(acc_ref.clone())
                                                                .into(),
                                                            facts: Some(IntegrationStatePart {
                                                                format: Some(IntegrationFormat {
                                                                    name: "relay.state.v1".into(),
                                                                    version: 1,
                                                                    ..Default::default()
                                                                })
                                                                .into(),
                                                                scope: Some(scope).into(),
                                                                length: facts_bytes.len() as u32,
                                                                digest: Some(IntegrationDigest {
                                                                    value: blake3::hash(
                                                                        &facts_bytes,
                                                                    )
                                                                    .as_bytes()
                                                                    .to_vec(),
                                                                    ..Default::default()
                                                                })
                                                                .into(),
                                                                value: facts_bytes,
                                                                ..Default::default()
                                                            })
                                                            .into(),
                                                            ..Default::default()
                                                        }),
                                                    ),
                                                ),
                                                ..Default::default()
                                            })
                                            .into(),
                                            remote_account: Some(api::IntegrationRemoteAccount {
                                                reference: Some(acc_ref).into(),
                                                revision: binding.credential_revision,
                                                ..Default::default()
                                            })
                                            .into(),
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    } else {
                                        api::SessionReceipt {
                                            response: Some(api::SessionInspection {
                                                binding_digest: Some(scope).into(),
                                                observation: Some(
                                                    api::session_inspection::Observation::Unauthenticated(
                                                        api::SessionRejection::SESSION_REJECTION_EXPIRED
                                                            .into(),
                                                    ),
                                                ),
                                                ..Default::default()
                                            })
                                            .into(),
                                            ..Default::default()
                                        }
                                        .encode_to_vec()
                                    }
                                }
                                "/trove.management.v1.ManagementService/SelectOperation" => {
                                    let req_msg = ExternalSelect::decode_from_slice(&raw).unwrap();
                                    let select =
                                        SelectOperation::try_from(req_msg.clone()).unwrap();
                                    let execution = &select.execution;
                                    let binding = &execution.binding;
                                    let account = binding.remote_account.as_ref().unwrap();
                                    assert_eq!(binding.identity_format.name, "relay.identity.v1");
                                    assert_eq!(binding.state_format.name, "relay.state.v1");
                                    assert_eq!(binding.capability_version, 1);
                                    assert_eq!(binding.provider.artifact, "relay-v1");
                                    assert_eq!(account.reference.format.name, "relay.account.v1");
                                    assert_eq!(account.reference.key, "relay-user-1");
                                    assert_eq!(account.revision, 3);
                                    assert_eq!(execution.source.format, binding.state_format);
                                    assert_eq!(execution.source.bytes, b"relay:target:99");
                                    let selection = &select.selection;
                                    assert_eq!(selection.selected, select.operation.key);
                                    assert_eq!(selection.selected.format, binding.identity_format);
                                    assert_eq!(
                                        selection.origin.provider.provider_id,
                                        "trove.site-a"
                                    );
                                    assert_eq!(selection.origin.provider.artifact, "site-a-v1");
                                    assert_eq!(
                                        selection.origin.account.id.to_string(),
                                        origin_acc_id
                                    );
                                    assert_eq!(
                                        selection.origin.source.id.to_string(),
                                        origin_src_id
                                    );
                                    assert_eq!(
                                        selection.material.format.name,
                                        "site-a.selection.v1"
                                    );
                                    assert_eq!(
                                        selection.material.format,
                                        execution.selection.format
                                    );
                                    assert_eq!(selection.material.bytes, execution.selection.bytes);
                                    assert_eq!(
                                        selection.material.bytes,
                                        br#"{"quality":"original","raw":true}"#
                                    );
                                    let op_id = req_msg.operation.as_option().unwrap().id.clone();
                                    let mut receipt = ExternalReceipt {
                                        command_id: req_msg.command_id,
                                        operation: req_msg.operation,
                                        binding: req_msg
                                            .execution
                                            .as_option()
                                            .unwrap()
                                            .binding
                                            .clone(),
                                        selection: req_msg.selection,
                                        revision: 1,
                                        state: ExternalState::EXTERNAL_STATE_SELECTED.into(),
                                        locally_drained: true,
                                        ..Default::default()
                                    };
                                    if selection.selected.key == "relay:key:changed-origin" {
                                        receipt
                                            .selection
                                            .as_option_mut()
                                            .unwrap()
                                            .origin
                                            .as_option_mut()
                                            .unwrap()
                                            .source
                                            .as_option_mut()
                                            .unwrap()
                                            .revision += 1;
                                    } else {
                                        state.lock().unwrap().insert(op_id, receipt.clone());
                                    }
                                    receipt.encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/QuoteOperation" => {
                                    let req_msg = ExternalQuote::decode_from_slice(&raw).unwrap();
                                    let mut map = state.lock().unwrap();
                                    let receipt = map.get_mut(&req_msg.operation_id).unwrap();
                                    assert_eq!(receipt.revision, req_msg.expected_revision);
                                    let frozen = try_from_with_anchor(
                                        |r: &OperationReceipt| &r.binding,
                                        receipt.binding.as_option().unwrap().clone(),
                                    )
                                    .unwrap();
                                    let scope = canonical_integration_digest(&(
                                        "trove.integration.v1/binding",
                                        &frozen,
                                    ))
                                    .unwrap();
                                    let fmt = receipt
                                        .binding
                                        .as_option()
                                        .unwrap()
                                        .state_format
                                        .as_option()
                                        .unwrap()
                                        .clone();
                                    let req_bytes = b"{\"target\":\"relay:target:99\"}".to_vec();
                                    let conf_bytes = if incomplete_quote
                                        .load(std::sync::atomic::Ordering::SeqCst)
                                    {
                                        br#"{"fields":{"file_id":"opaque","rate":"1","min_fz":"9"}}"#.to_vec()
                                    } else {
                                        br#"{
                                            "fields": {
                                                "html_file_name": "bundle.zip",
                                                "html_file_size": 10.00000000000000000001,
                                                "consume": 0.123456789012345678900,
                                                "rate": "1.00",
                                                "min_fz": 0.100,
                                                "file_id": "opaque",
                                                "secret_token": "private"
                                            },
                                            "additional_confirmation": true
                                        }"#
                                        .to_vec()
                                    };
                                    let req_mat = IntegrationMaterial {
                                        format: Some(fmt.clone()).into(),
                                        scope: Some(IntegrationDigest {
                                            value: scope.to_vec(),
                                            ..Default::default()
                                        })
                                        .into(),
                                        length: req_bytes.len() as u32,
                                        digest: Some(IntegrationDigest {
                                            value: blake3::hash(&req_bytes).as_bytes().to_vec(),
                                            ..Default::default()
                                        })
                                        .into(),
                                        value: req_bytes,
                                        ..Default::default()
                                    };
                                    let conf_mat = IntegrationMaterial {
                                        format: Some(fmt).into(),
                                        scope: Some(IntegrationDigest {
                                            value: scope.to_vec(),
                                            ..Default::default()
                                        })
                                        .into(),
                                        length: conf_bytes.len() as u32,
                                        digest: Some(IntegrationDigest {
                                            value: blake3::hash(&conf_bytes).as_bytes().to_vec(),
                                            ..Default::default()
                                        })
                                        .into(),
                                        value: conf_bytes,
                                        ..Default::default()
                                    };
                                    let typed_req_mat = try_from_with_anchor(
                                        |r: &OperationReceipt| &r.selection.material,
                                        req_mat.clone(),
                                    )
                                    .unwrap();
                                    let req_mat_digest =
                                        canonical_integration_digest(&typed_req_mat).unwrap();
                                    receipt.revision += 1;
                                    receipt.state = ExternalState::EXTERNAL_STATE_QUOTED.into();
                                    receipt.command_id = req_msg.command_id;
                                    receipt.quote = Some(api::ExternalQuoteProposal {
                                        binding_digest: Some(IntegrationDigest {
                                            value: scope.to_vec(),
                                            ..Default::default()
                                        })
                                        .into(),
                                        operation: receipt.operation.clone(),
                                        operation_revision: receipt.revision,
                                        quote_id: uuid::Uuid::now_v7().to_string(),
                                        selection_digest: Some(IntegrationDigest {
                                            value: vec![1_u8; 32],
                                            ..Default::default()
                                        })
                                        .into(),
                                        request: Some(req_mat).into(),
                                        request_digest: Some(IntegrationDigest {
                                            value: req_mat_digest.to_vec(),
                                            ..Default::default()
                                        })
                                        .into(),
                                        confirmation: Some(conf_mat).into(),
                                        ..Default::default()
                                    })
                                    .into();
                                    receipt.encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/GetOperation" => {
                                    let req_msg =
                                        ManagementExternalId::decode_from_slice(&raw).unwrap();
                                    let map = state.lock().unwrap();
                                    map.get(&req_msg.operation_id).unwrap().encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/ListOperations" => {
                                    let req_msg = ExternalPage::decode_from_slice(&raw).unwrap();
                                    let map = state.lock().unwrap();
                                    let mut page = api::ExternalOperations::default();
                                    let after = Bound::Excluded(req_msg.after.unwrap_or_default());
                                    for (id, receipt) in map.range((after, Bound::Unbounded)) {
                                        if receipt
                                            .binding
                                            .as_option()
                                            .and_then(|b| b.source.as_option())
                                            .is_some_and(|s| s.id == req_msg.source_id)
                                        {
                                            page.operations.push(receipt.clone());
                                            if page.operations.len() == req_msg.limit as usize {
                                                page.next = Some(id.clone());
                                                break;
                                            }
                                        }
                                    }
                                    page.encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/ConfirmOperation" => {
                                    let req_msg = ExternalConfirm::decode_from_slice(&raw).unwrap();
                                    // Verify ConfirmOperation passes strict Management TryFrom + exact digests!
                                    assert!(ConfirmOperation::try_from(req_msg.clone()).is_ok());
                                    assert!(req_msg.accept_exact_request);
                                    let mut map = state.lock().unwrap();
                                    let receipt = map.get_mut(&req_msg.operation_id).unwrap();
                                    let consent = req_msg.consent.as_option().unwrap();
                                    // Simulate durable Management idempotent replay when command_id matches!
                                    if receipt.revision == req_msg.expected_revision + 1
                                        && receipt.consent.as_option().is_some_and(|c| {
                                            c.confirmation_id == req_msg.command_id
                                        })
                                    {
                                        receipt.encode_to_vec()
                                    } else {
                                        assert_eq!(receipt.revision, req_msg.expected_revision);
                                        let quote = try_from_with_anchor(
                                            |r: &OperationReceipt| r.quote.as_ref().unwrap(),
                                            receipt.quote.as_option().unwrap().clone(),
                                        )
                                        .unwrap();
                                        let expected_quote_digest =
                                            canonical_integration_digest(&quote).unwrap();
                                        let expected_conf_digest =
                                            canonical_integration_digest(&quote.confirmation)
                                                .unwrap();
                                        assert_eq!(
                                            consent.quote_digest.as_option().unwrap().value,
                                            expected_quote_digest
                                        );
                                        assert_eq!(
                                            consent.confirmation_digest.as_option().unwrap().value,
                                            expected_conf_digest
                                        );
                                        receipt.revision += 1;
                                        receipt.command_id = req_msg.command_id;
                                        receipt.consent = req_msg.consent;
                                        receipt.encode_to_vec()
                                    }
                                }
                                "/trove.management.v1.ManagementService/DispatchOperation" => {
                                    let req_msg =
                                        ExternalDispatch::decode_from_slice(&raw).unwrap();
                                    assert!(DispatchOperation::try_from(req_msg.clone()).is_ok());
                                    if fail_dispatch.load(std::sync::atomic::Ordering::SeqCst) {
                                        return Ok::<_, Infallible>(err_resp(
                                            503,
                                            "unavailable",
                                            "connection dropped after send",
                                        ));
                                    }
                                    let mut map = state.lock().unwrap();
                                    let receipt = map.get_mut(&req_msg.operation_id).unwrap();
                                    assert_eq!(receipt.revision, req_msg.expected_revision);
                                    receipt.revision += 1;
                                    receipt.state = ExternalState::EXTERNAL_STATE_ACCEPTED.into();
                                    receipt.command_id = req_msg.command_id;
                                    receipt.encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/InspectOperation" => {
                                    let req_msg = ExternalInspect::decode_from_slice(&raw).unwrap();
                                    let mut map = state.lock().unwrap();
                                    let receipt = map.get_mut(&req_msg.operation_id).unwrap();
                                    let frozen = try_from_with_anchor(
                                        |r: &OperationReceipt| &r.binding,
                                        receipt.binding.as_option().unwrap().clone(),
                                    )
                                    .unwrap();
                                    let scope = canonical_integration_digest(&(
                                        "trove.integration.v1/binding",
                                        &frozen,
                                    ))
                                    .unwrap();
                                    let fmt = receipt
                                        .binding
                                        .as_option()
                                        .unwrap()
                                        .state_format
                                        .as_option()
                                        .unwrap()
                                        .clone();
                                    let obs = b"{\"ready\":true}".to_vec();
                                    receipt.observation = Some(api::ExternalInspection {
                                        outcome: Some(external_inspection::Outcome::Ready(
                                            Box::new(api::ExternalReadyVersion {
                                                reference: Some(IntegrationReference {
                                                    format: Some(IntegrationFormat {
                                                        name: "relay.ref.v1".into(),
                                                        version: 1,
                                                        ..Default::default()
                                                    })
                                                    .into(),
                                                    key: "remote:ref:99".into(),
                                                    ..Default::default()
                                                })
                                                .into(),
                                                target: Some(api::IntegrationTarget {
                                                    id: "remote:file:99".into(),
                                                    display_name: "bundle.zip".into(),
                                                    version: "v1".into(),
                                                    directory: false,
                                                    size: Some(10_485_760),
                                                    ..Default::default()
                                                })
                                                .into(),
                                                observation: Some(IntegrationMaterial {
                                                    format: Some(fmt).into(),
                                                    scope: Some(IntegrationDigest {
                                                        value: scope.to_vec(),
                                                        ..Default::default()
                                                    })
                                                    .into(),
                                                    length: obs.len() as u32,
                                                    digest: Some(IntegrationDigest {
                                                        value: blake3::hash(&obs)
                                                            .as_bytes()
                                                            .to_vec(),
                                                        ..Default::default()
                                                    })
                                                    .into(),
                                                    value: obs,
                                                    ..Default::default()
                                                })
                                                .into(),
                                                ..Default::default()
                                            }),
                                        )),
                                        ..Default::default()
                                    })
                                    .into();
                                    receipt.encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/PublishOperation" => {
                                    let req_msg = ExternalPublish::decode_from_slice(&raw).unwrap();
                                    assert!(PublishOperation::try_from(req_msg.clone()).is_ok());
                                    let mut map = state.lock().unwrap();
                                    let receipt = map.get_mut(&req_msg.operation_id).unwrap();
                                    receipt.revision += 1;
                                    receipt.publication = Some(api::ExternalPublication {
                                        request: Some(api::PublicationSubmitJob {
                                            key: Some(api::PublicationJobKey {
                                                namespace: "trove".into(),
                                                command_id: req_msg.command_id.clone(),
                                                ..Default::default()
                                            })
                                            .into(),
                                            ..Default::default()
                                        })
                                        .into(),
                                        completed: Some(api::PublicationCompleted {
                                            root_item_id: "published-work-99".into(),
                                            ..Default::default()
                                        })
                                        .into(),
                                        ..Default::default()
                                    })
                                    .into();
                                    receipt.encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/CancelOperation" => {
                                    let req_msg = ExternalCancel::decode_from_slice(&raw).unwrap();
                                    let mut map = state.lock().unwrap();
                                    let receipt = map.get_mut(&req_msg.operation_id).unwrap();
                                    receipt.revision += 1;
                                    receipt.state = ExternalState::EXTERNAL_STATE_WITHDRAWN.into();
                                    receipt.cancel_requested = true;
                                    receipt.encode_to_vec()
                                }
                                "/trove.management.v1.ManagementService/ListJobs" => api::Jobs {
                                    jobs: vec![
                                        Job {
                                            command_id: pub_job_cmd,
                                            source_id: pub_src_id,
                                            state: "completed".into(),
                                            targets: 1,
                                            published_files: 1,
                                            ..Default::default()
                                        },
                                        Job {
                                            command_id: uuid::Uuid::now_v7().to_string(),
                                            source_id: reg_src_id,
                                            state: "failed".into(),
                                            targets: 1,
                                            published_files: 0,
                                            ..Default::default()
                                        },
                                    ],
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                                "/trove.management.v1.ManagementService/ListMappings" => {
                                    api::Mappings {
                                        mappings: vec![api::Mapping {
                                            provider: "trove.site-a".into(),
                                            remote_id: "media:published:1".into(),
                                            version: "v1".into(),
                                            item_id: "catalog-item-1".into(),
                                            source_id: pub_src_id,
                                            target_key: "k1".into(),
                                            ..Default::default()
                                        }],
                                        ..Default::default()
                                    }
                                    .encode_to_vec()
                                }
                                other => panic!("unexpected RPC path: {other}"),
                            };
                            let response = Response::builder()
                                .header("content-type", "application/proto")
                                .body(connectrpc::ConnectRpcBody::Full(
                                    bytes::Bytes::from(reply_bytes).into(),
                                ))
                                .unwrap();
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(tls), svc)
                        .await;
                });
            }
        });

        let client = weft_core::client::Client::peer(
            &format!("https://{addr}"),
            &cert_pem,
            "test-token-for-remote-bridge-1234567890",
        )
        .unwrap();
        let (transport, cfg) = client.connection().unwrap();
        let remote_rpc = ManagementServiceClient::new(transport, cfg);

        let local_node_id = host.files.owner().identity().to_owned();
        let runtime = BridgeRuntime {
            observations: Default::default(),
            local_node_id: local_node_id.clone(),
            local_label: "Local Mac".into(),
            local_destination: Destination {
                workspace_id: "ws-local".into(),
                parent_item_id: None,
                route: RouteChoice {
                    selection: Some(route_choice::Selection::Direct(true)),
                    ..Default::default()
                },
                max_file_bytes: 100 * 1024 * 1024,
            },
            management: host.management().clone(),
            remotes: vec![RemoteBridgePeer {
                node_id: "nas-remote-1".into(),
                label: "Remote NAS".into(),
                workspace_id: "ws-remote".into(),
                parent_item_id: None,
                max_file_bytes: 100 * 1024 * 1024,
                has_scheduler: true,
                default_route_mode: None,
                rpc: remote_rpc,
            }],
        };

        let (updates, mut snapshots) = watch::channel(BridgeStateSnapshot::default());
        let stop = CancellationToken::new();
        let send = |action: BridgeAction| {
            runtime.handle_request(
                BridgeRequestFrame {
                    version: 1,
                    kind: trove_browser_helper::native::BridgeRequestKind::BridgeRequest,
                    request_id: uuid::Uuid::now_v7().to_string(),
                    action,
                },
                &updates,
                &stop,
            )
        };

        let base_select = |target: &str| ExternalOperationAction::Select {
            command_id: None,
            operation_id: None,
            account_id: None,
            route_mode: Some("direct".into()),
            target: target.into(),
            action_kind: "relay_download".into(),
            selection_json: Some(r#"{"quality":"original","raw":true}"#.into()),
            input_json: None,
            origin_provider: Some("trove.site-a".into()),
            origin_account_id: None,
            origin_source_target: Some("work:origin:99".into()),
            source_label: Some("bundle.zip".into()),
            work_external_id: Some("work:99".into()),
            source_format_name: "relay.state.v1".into(),
            source_format_version: 1,
            selection_format_name: "site-a.selection.v1".into(),
            selection_format_version: 1,
            selected_ref_format_name: "relay.identity.v1".into(),
            selected_ref_format_version: 1,
            selected_key: Some("relay:key:99".into()),
        };

        // 1) Local dispatch validation checks against live Management!
        let missing_node = send(BridgeAction::ExternalOperation {
            target_node_id: "ghost-node".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Get {
                operation_id: uuid::Uuid::now_v7().to_string(),
            },
        })
        .await;
        assert_eq!(
            missing_node.result,
            BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            }
        );

        let unaccepted_confirm = send(BridgeAction::ExternalOperation {
            target_node_id: local_node_id.clone(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Confirm {
                command_id: None,
                operation_id: uuid::Uuid::now_v7().to_string(),
                expected_revision: 2,
                accept_exact_request: false,
            },
        })
        .await;
        assert_eq!(
            unaccepted_confirm.result,
            BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            }
        );

        let local_missing_plugin = send(BridgeAction::ExternalOperation {
            target_node_id: local_node_id.clone(),
            provider: "trove.relay-provider".into(),
            operation: base_select("relay:target:local"),
        })
        .await;
        assert_eq!(
            local_missing_plugin.result,
            BridgeResult::Error {
                code: BridgeErrorCode::MissingPlugin,
                block_reason: None,
            }
        );

        let local_missing_op = send(BridgeAction::ExternalOperation {
            target_node_id: local_node_id.clone(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Get {
                operation_id: uuid::Uuid::now_v7().to_string(),
            },
        })
        .await;
        assert_eq!(
            local_missing_op.result,
            BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            }
        );

        // The remote exposes no manifest descriptor and has no inventory capability.
        let undeclared_provider = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.undeclared-provider".into(),
            operation: base_select("relay:target:99"),
        })
        .await;
        assert_eq!(
            undeclared_provider.result,
            BridgeResult::Error {
                code: BridgeErrorCode::MissingPlugin,
                block_reason: None,
            }
        );

        let remote_select = |operation| {
            send(BridgeAction::ExternalOperation {
                target_node_id: "nas-remote-1".into(),
                provider: "trove.relay-provider".into(),
                operation,
            })
        };
        for field in [
            "source_format_name",
            "selection_format_name",
            "selected_ref_format_name",
            "source_format_version",
            "selection_format_version",
            "selected_ref_format_version",
        ] {
            let mut bad_format = serde_json::to_value(base_select("relay:target:99")).unwrap();
            bad_format[field] = if field.ends_with("_name") {
                serde_json::json!("undeclared.format.v1")
            } else {
                serde_json::json!(2)
            };
            let response = remote_select(serde_json::from_value(bad_format).unwrap()).await;
            assert_eq!(
                response.result,
                BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                },
                "{field}"
            );
        }

        *session_user.lock().unwrap() = Some("different-user");
        let mismatch = remote_select(base_select("relay:target:99")).await;
        *session_user.lock().unwrap() = Some("relay-user-1");
        assert_eq!(
            mismatch.result,
            BridgeResult::Error {
                code: BridgeErrorCode::Conflict,
                block_reason: None,
            }
        );
        let mut changed_origin = base_select("relay:target:99");
        if let ExternalOperationAction::Select { selected_key, .. } = &mut changed_origin {
            *selected_key = Some("relay:key:changed-origin".into());
        }
        // A lookup for a different provider or an altered origin in the receipt must fail.
        for operation in [base_select("work:origin:99"), changed_origin] {
            assert_eq!(
                remote_select(operation).await.result,
                BridgeResult::Error {
                    code: BridgeErrorCode::Conflict,
                    block_reason: None,
                }
            );
        }
        assert!(server_state.lock().unwrap().is_empty());

        // #5: Fail closed when ANY enabled candidate account's credential_state fails!
        fail_cred_lookup.store(true, std::sync::atomic::Ordering::SeqCst);
        let cred_err_sel = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: base_select("relay:target:99"),
        })
        .await;
        fail_cred_lookup.store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            cred_err_sel.result,
            BridgeResult::Error {
                code: BridgeErrorCode::NodeOffline,
                block_reason: None,
            }
        );

        // #4: Fail closed when InspectSession reports Unauthenticated!
        *session_user.lock().unwrap() = None;
        let unauth_sel = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: base_select("relay:target:99"),
        })
        .await;
        *session_user.lock().unwrap() = Some("relay-user-1");
        assert_eq!(
            unauth_sel.result,
            BridgeResult::Error {
                code: BridgeErrorCode::NoReadyAccount,
                block_reason: None,
            }
        );

        // 3) Full Remote lifecycle over Connect ManagementServiceClient (paginated account -> InspectSession -> Select -> Quote -> Confirm + Replay -> Uncertain Dispatch -> Dispatch -> List -> Inspect -> Publish -> Cancel)!
        let op_id = uuid::Uuid::now_v7().to_string();
        let mut full_sel = base_select("relay:target:99");
        if let ExternalOperationAction::Select { operation_id, .. } = &mut full_sel {
            *operation_id = Some(op_id.clone());
        }
        let select_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: full_sel,
        })
        .await;
        let BridgeResult::ExternalOperation { result: selected } = select_resp.result else {
            panic!(
                "expected ExternalOperation selected, got {:?}",
                select_resp.result
            );
        };
        assert_eq!(selected.state, ExternalOperationState::Selected);
        assert_eq!(selected.revision, 1);

        // Ancillary fields alone are not a price or a target.
        return_incomplete_quote.store(true, std::sync::atomic::Ordering::SeqCst);
        let incomplete_quote_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Quote {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 1,
                route_mode: Some("direct".into()),
            },
        })
        .await;
        return_incomplete_quote.store(false, std::sync::atomic::Ordering::SeqCst);
        let BridgeResult::ExternalOperation {
            result: incomplete_quoted,
        } = incomplete_quote_resp.result
        else {
            panic!("expected quoted receipt");
        };
        assert!(!incomplete_quoted.quote.as_ref().unwrap().preview_complete);
        assert_eq!(incomplete_quoted.revision, 2);
        let blocked = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Confirm {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 2,
                accept_exact_request: true,
            },
        })
        .await;
        assert!(matches!(
            blocked.result,
            BridgeResult::Error {
                code: BridgeErrorCode::Conflict,
                ..
            }
        ));

        // Full verified quote preview sets preview_complete = true and populates structured fields!
        let quote_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Quote {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 2,
                route_mode: Some("direct".into()),
            },
        })
        .await;
        let BridgeResult::ExternalOperation { result: quoted } = quote_resp.result else {
            panic!(
                "expected ExternalOperation quoted, got {:?}",
                quote_resp.result
            );
        };
        assert_eq!(quoted.state, ExternalOperationState::Quoted);
        assert_eq!(quoted.revision, 3);
        let q = quoted.quote.as_ref().expect("quote summary");
        assert!(q.preview_complete);
        assert_eq!(q.display_name.as_deref(), Some("bundle.zip"));
        assert_eq!(q.size_bytes, None);
        assert_eq!(q.size_label.as_deref(), Some("10.00000000000000000001"));
        assert_eq!(q.cost.as_deref(), Some("0.123456789012345678900"));
        assert_eq!(q.rate.as_deref(), Some("1.00"));
        assert_eq!(q.unit, None);
        assert_eq!(
            q.fields
                .iter()
                .map(|f| (f.label.as_str(), f.value.as_str()))
                .collect::<Vec<_>>(),
            [("additional_confirmation", "true"), ("min_fz", "0.100")]
        );
        assert_eq!(q.quote_digest.as_deref().map(str::len), Some(64));
        assert_eq!(q.confirmation_digest.as_deref().map(str::len), Some(64));

        let confirm_cmd = uuid::Uuid::now_v7().to_string();
        let confirm_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Confirm {
                command_id: Some(confirm_cmd.clone()),
                operation_id: op_id.clone(),
                expected_revision: 3,
                accept_exact_request: true,
            },
        })
        .await;
        let BridgeResult::ExternalOperation { result: confirmed } = confirm_resp.result else {
            panic!(
                "expected ExternalOperation confirmed, got {:?}",
                confirm_resp.result
            );
        };
        assert_eq!(confirmed.revision, 4);
        assert_eq!(
            confirmed.confirmation_id.as_deref(),
            Some(confirm_cmd.as_str())
        );

        // #7: Exact Confirm replay with same command_id & original expected_revision reaches ConfirmOperation idempotency!
        let replay_confirm_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Confirm {
                command_id: Some(confirm_cmd.clone()),
                operation_id: op_id.clone(),
                expected_revision: 3,
                accept_exact_request: true,
            },
        })
        .await;
        let BridgeResult::ExternalOperation {
            result: replayed_confirm,
        } = replay_confirm_resp.result
        else {
            panic!(
                "expected idempotent confirm replay to succeed, got {:?}",
                replay_confirm_resp.result
            );
        };
        assert_eq!(replayed_confirm.revision, 4);
        assert_eq!(
            replayed_confirm.confirmation_id.as_deref(),
            Some(confirm_cmd.as_str())
        );

        // #7: Mismatched command_id replay is STILL rejected with Conflict!
        let mismatched_confirm_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Confirm {
                command_id: Some(uuid::Uuid::now_v7().to_string()),
                operation_id: op_id.clone(),
                expected_revision: 3,
                accept_exact_request: true,
            },
        })
        .await;
        assert_eq!(
            mismatched_confirm_resp.result,
            BridgeResult::Error {
                code: BridgeErrorCode::Conflict,
                block_reason: None,
            }
        );

        // #8: Uncertain transport drop on remote Dispatch returns ExternalOperationUncertain (NOT NodeOffline)!
        let uncertain_dispatch_cmd = uuid::Uuid::now_v7().to_string();
        fail_dispatch_unavailable.store(true, std::sync::atomic::Ordering::SeqCst);
        let uncertain_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Dispatch {
                command_id: Some(uncertain_dispatch_cmd.clone()),
                operation_id: op_id.clone(),
                expected_revision: 4,
                confirmation_id: confirm_cmd.clone(),
                route_mode: Some("direct".into()),
            },
        })
        .await;
        fail_dispatch_unavailable.store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            uncertain_resp.result,
            BridgeResult::ExternalOperationUncertain {
                target_node_id: "nas-remote-1".into(),
                provider: "trove.relay-provider".into(),
                operation_id: op_id.clone(),
                command_id: uncertain_dispatch_cmd,
                external_op: "dispatch".into(),
                code: BridgeErrorCode::Unconfirmed,
            }
        );

        // Normal Dispatch succeeds!
        snapshots.mark_unchanged();
        let dispatch_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Dispatch {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 4,
                confirmation_id: confirm_cmd,
                route_mode: Some("direct".into()),
            },
        })
        .await;
        let BridgeResult::ExternalOperation { result: dispatched } = dispatch_resp.result else {
            panic!(
                "expected ExternalOperation dispatched, got {:?}",
                dispatch_resp.result
            );
        };
        assert_eq!(dispatched.state, ExternalOperationState::Accepted);
        assert_eq!(dispatched.revision, 5);
        assert!(snapshots.has_changed().unwrap());
        assert_eq!(snapshots.borrow_and_update().nodes.len(), 2);

        // A popup follows this push with Get on the still-unpublished import.
        let lookup = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Get {
                operation_id: op_id.clone(),
            },
        })
        .await;
        assert_eq!(
            lookup.result,
            BridgeResult::ExternalOperation { result: dispatched }
        );
        assert!(!snapshots.has_changed().unwrap());

        // The first 16 operations share the target but belong to another work.
        // The requested work must recover its operation from the second page.
        {
            let mut map = server_state.lock().unwrap();
            let mut other = map[&op_id].clone();
            other
                .selection
                .as_option_mut()
                .unwrap()
                .origin
                .as_option_mut()
                .unwrap()
                .source
                .as_option_mut()
                .unwrap()
                .id = published_source_id.clone();
            for n in 1..=16 {
                let id = format!("00000000-0000-7000-8000-{n:012}");
                other.operation.as_option_mut().unwrap().id = id.clone();
                map.insert(id, other.clone());
            }
        }
        let list_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::List {
                target: Some("relay:target:99".into()),
                origin_provider: Some("trove.site-a".into()),
                origin_source_target: Some("work:origin:99".into()),
                limit: Some(16),
            },
        })
        .await;
        let BridgeResult::ExternalOperations { operations } = list_resp.result else {
            panic!("expected ExternalOperations, got {:?}", list_resp.result);
        };
        assert_eq!(operations.len(), 1);
        assert_eq!(operations[0].operation_id, op_id);
        assert_eq!(operations[0].target.as_deref(), Some("relay:target:99"));

        let different_origin = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::List {
                target: Some("relay:target:99".into()),
                origin_provider: Some("trove.site-a".into()),
                origin_source_target: Some("work:registered:2".into()),
                limit: Some(16),
            },
        })
        .await;
        assert_eq!(
            different_origin.result,
            BridgeResult::ExternalOperations { operations: vec![] }
        );
        let empty_list_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::List {
                target: Some("relay:target:missing".into()),
                origin_provider: None,
                origin_source_target: None,
                limit: Some(16),
            },
        })
        .await;
        assert_eq!(
            empty_list_resp.result,
            BridgeResult::ExternalOperations {
                operations: Vec::new(),
            }
        );

        assert!(
            !snapshots.has_changed().unwrap(),
            "List must not push state"
        );
        let inspect_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Inspect {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 5,
                route_mode: Some("direct".into()),
            },
        })
        .await;
        let BridgeResult::ExternalOperation { result: inspected } = inspect_resp.result else {
            panic!(
                "expected ExternalOperation inspected, got {:?}",
                inspect_resp.result
            );
        };
        assert_eq!(inspected.ready_digest.as_deref().map(str::len), Some(64));
        assert!(
            snapshots.has_changed().unwrap(),
            "Inspect updates the receipt"
        );

        // Publish automatically resolves ready_digest from GetOperation when omitted!
        let publish_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Publish {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 5,
                ready_digest: None,
                name: None,
                route_mode: Some("direct".into()),
            },
        })
        .await;
        let BridgeResult::ExternalOperation { result: published } = publish_resp.result else {
            panic!(
                "expected ExternalOperation published, got {:?}",
                publish_resp.result
            );
        };
        assert_eq!(
            published.published_file_id.as_deref(),
            Some("published-work-99")
        );

        let cancel_resp = send(BridgeAction::ExternalOperation {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation: ExternalOperationAction::Cancel {
                command_id: None,
                operation_id: op_id,
                expected_revision: 6,
            },
        })
        .await;
        let BridgeResult::ExternalOperation { result: cancelled } = cancel_resp.result else {
            panic!(
                "expected ExternalOperation cancelled, got {:?}",
                cancel_resp.result
            );
        };
        assert_eq!(cancelled.state, ExternalOperationState::Withdrawn);
        assert!(cancelled.cancel_requested);

        // #19: CheckCatalogDedup separates confirmed published works/media from source-only (failed/pending) registrations!
        let dedup_resp = send(BridgeAction::CheckCatalogDedup {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.site-a".into(),
            work_external_ids: vec![
                "work:published:1".into(),
                "work:registered:2".into(),
                "work:absent:3".into(),
            ],
            media_external_ids: vec!["media:published:1".into(), "media:absent:2".into()],
        })
        .await;
        let BridgeResult::CatalogDedup { dedup } = dedup_resp.result else {
            panic!("expected CatalogDedup, got {:?}", dedup_resp.result);
        };
        assert_eq!(dedup.existing_work_ids, vec!["work:published:1"]);
        assert_eq!(dedup.registered_work_ids, vec!["work:registered:2"]);
        assert_eq!(dedup.existing_media_ids, vec!["media:published:1"]);
        assert!(dedup.registered_media_ids.is_empty());

        let paths = recorded_calls.lock().unwrap().clone();
        assert!(!paths.iter().any(|p| p.ends_with("/AccountInventory")));
        assert!(paths.iter().any(|p| p.ends_with("/InspectSession")));
        assert!(paths.iter().any(|p| p.ends_with("/SelectOperation")));
        assert!(paths.iter().any(|p| p.ends_with("/QuoteOperation")));
        assert!(paths.iter().any(|p| p.ends_with("/ConfirmOperation")));
        assert!(paths.iter().any(|p| p.ends_with("/DispatchOperation")));
        assert!(paths.iter().any(|p| p.ends_with("/ListOperations")));
        assert!(paths.iter().any(|p| p.ends_with("/InspectOperation")));
        assert!(paths.iter().any(|p| p.ends_with("/PublishOperation")));
        assert!(paths.iter().any(|p| p.ends_with("/CancelOperation")));
        assert!(paths.iter().any(|p| p.ends_with("/ListJobs")));
        assert!(paths.iter().any(|p| p.ends_with("/ListMappings")));

        server_task.abort();
        // `local_missing_op` intentionally exercised local `Management::get_operation` NotFound,
        // which Management records as its retained first_failure on close.
        let close_res = host.close().await;
        assert!(
            matches!(
                close_res,
                Err(Error::Execution(ref f)) if matches!(f.cause, trove_management::Error::NotFound)
            ),
            "expected close to report retained NotFound from local get_operation, got {close_res:?}"
        );
    }

    fn rustls_pki_types_private_key(
        der: Vec<u8>,
    ) -> tokio_rustls::rustls::pki_types::PrivateKeyDer<'static> {
        tokio_rustls::rustls::pki_types::PrivateKeyDer::Pkcs8(der.into())
    }

    async fn spawn_test_profile(
        native_dir: &std::path::Path,
        origin: &str,
        browser_id: &str,
    ) -> (
        tokio::io::DuplexStream,
        tokio::io::DuplexStream,
        tokio::task::JoinHandle<std::result::Result<(), native::Error>>,
    ) {
        let (mut browser_read, host_write) = tokio::io::duplex(64 * 1024);
        let (host_read, mut browser_write) = tokio::io::duplex(64 * 1024);
        let cfg = native::Config {
            directory: native_dir.to_path_buf(),
            extension_origin: origin.into(),
        };
        let handle =
            tokio::spawn(async move { native::run_host(cfg, host_read, host_write).await });
        write_frame(
            &mut browser_write,
            &serde_json::json!({ "version": 1, "type": "hello", "browser_id": browser_id }),
        )
        .await;
        // Consume the initial unavailable credential_status frame emitted on hello.
        let initial = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut browser_read))
            .await
            .unwrap();
        assert_eq!(initial["type"], "credential_status");
        let sock = native_dir.join(format!("{browser_id}.sock"));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !sock.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        (browser_read, browser_write, handle)
    }

    async fn next_bridge_state_with_connected<R: tokio::io::AsyncRead + Unpin>(
        r: &mut R,
        expected_connected: bool,
    ) -> serde_json::Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let frame = read_frame(r).await;
                if frame["type"] == "bridge_state"
                    && frame["state"]["host_connected"] == expected_connected
                {
                    return frame;
                }
            }
        })
        .await
        .unwrap()
    }

    async fn check_catalog_dedup_when_ready<
        R: tokio::io::AsyncRead + Unpin,
        W: tokio::io::AsyncWrite + Unpin,
    >(
        reader: &mut R,
        writer: &mut W,
        target_node_id: &str,
    ) -> serde_json::Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let req_id = uuid::Uuid::now_v7().to_string();
                write_frame(
                    writer,
                    &serde_json::json!({
                        "version": 1,
                        "type": "bridge_request",
                        "request_id": req_id,
                        "action": {
                            "kind": "check_catalog_dedup",
                            "target_node_id": target_node_id,
                            "provider": "trove.browser",
                            "work_external_ids": ["work:missing"],
                            "media_external_ids": ["media:missing"]
                        }
                    }),
                )
                .await;
                loop {
                    let frame = read_frame(reader).await;
                    if frame["type"] == "bridge_response" && frame["request_id"] == req_id {
                        if frame["result"]["type"] == "error"
                            && frame["result"]["code"] == "host_unavailable"
                        {
                            // Controller UDS stream is still finishing BridgeAttach; retry cleanly.
                            tokio::task::yield_now().await;
                            break;
                        }
                        return frame;
                    }
                }
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn auto_discovery_attaches_late_profiles_reattaches_after_disconnect_and_drains_on_close()
    {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        // Deliberately point at a native_dir that does NOT exist yet at bridge startup.
        let native_dir = dir.path().join("native-absent");
        assert!(!native_dir.exists());

        let origin = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let host = TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("library"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        host.management()
            .enable_route(api::RouteEnable {
                node_id: "direct".into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();

        let bridge = host
            .enable_native_browser_bridge(NativeBridgeConfig {
                native_dir: native_dir.clone(),
                extension_origin: origin.into(),
                browser_id: None,
                local_label: "Auto Mac".into(),
                local_destination: Destination {
                    workspace_id: "ws-local".into(),
                    parent_item_id: None,
                    route: RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    },
                    max_file_bytes: 1024 * 1024,
                },
                remotes: Vec::new(),
                poll_interval: Some(Duration::from_millis(20)),
            })
            .unwrap();

        // 1) Profile 1 socket created AFTER bridge startup attaches automatically.
        let profile1 = uuid::Uuid::now_v7().to_string();
        let (mut p1_read, p1_write, p1_host) =
            spawn_test_profile(&native_dir, origin, &profile1).await;
        let p1_state = next_bridge_state_with_connected(&mut p1_read, true).await;
        assert_eq!(p1_state["state"]["nodes"][0]["label"], "Auto Mac");
        let local_node_id = p1_state["state"]["nodes"][0]["node_id"]
            .as_str()
            .unwrap()
            .to_owned();

        // 2) Concurrent second profile also attaches automatically.
        let profile2 = uuid::Uuid::now_v7().to_string();
        let (mut p2_read, mut p2_write, p2_host) =
            spawn_test_profile(&native_dir, origin, &profile2).await;
        let p2_state = next_bridge_state_with_connected(&mut p2_read, true).await;
        assert_eq!(p2_state["state"]["nodes"][0]["node_id"], local_node_id);

        // 3) Simulate Profile 1 disconnect (Chrome exit / extension reload), then recreate socket.
        drop(p1_write);
        drop(p1_read);
        p1_host.await.unwrap().unwrap();
        assert!(!native_dir.join(format!("{profile1}.sock")).exists());

        let (mut p1_read_2, mut p1_write_2, p1_host_2) =
            spawn_test_profile(&native_dir, origin, &profile1).await;
        let reattached = next_bridge_state_with_connected(&mut p1_read_2, true).await;
        assert_eq!(reattached["state"]["nodes"][0]["label"], "Auto Mac");

        // Verify interactive RPC works on the re-attached profile and concurrent Profile 2.
        let dedup_1 =
            check_catalog_dedup_when_ready(&mut p1_read_2, &mut p1_write_2, &local_node_id).await;
        assert_eq!(dedup_1["result"]["type"], "catalog_dedup");
        let dedup_2 =
            check_catalog_dedup_when_ready(&mut p2_read, &mut p2_write, &local_node_id).await;
        assert_eq!(dedup_2["result"]["type"], "catalog_dedup");

        // 4) bridge.close() cancels root token, emits host_connected=false, and drains all tasks.
        tokio::time::timeout(Duration::from_secs(5), bridge.close())
            .await
            .unwrap()
            .unwrap();
        let p1_closed = next_bridge_state_with_connected(&mut p1_read_2, false).await;
        assert_eq!(p1_closed["state"]["host_connected"], false);
        let p2_closed = next_bridge_state_with_connected(&mut p2_read, false).await;
        assert_eq!(p2_closed["state"]["host_connected"], false);

        host.close().await.unwrap();
        drop(p1_write_2);
        drop(p1_read_2);
        drop(p2_write);
        drop(p2_read);
        p1_host_2.await.unwrap().unwrap();
        p2_host.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn remote_snapshots_prioritize_active_commands_and_apply_route_overrides() {
        use buffa::Message;
        use http_body_util::BodyExt;
        use hyper::{Request, Response, body::Incoming, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::convert::Infallible;

        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let native_dir = dir.path().join("native");
        let origin = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

        let host = TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("library"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();

        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert_pem = cert.cert.pem();
        let cert_der = cert.cert.der().clone();
        let key_der = rustls_pki_types_private_key(cert.signing_key.serialize_der());
        #[allow(deprecated)]
        let crypto_provider = tokio_rustls::rustls::crypto::ring::default_provider();
        let mut tls_cfg =
            tokio_rustls::rustls::ServerConfig::builder_with_provider(Arc::new(crypto_provider))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert_der], key_der)
                .unwrap();
        tls_cfg.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let path = req.uri().path().to_owned();
                        let reply_bytes = match path.as_str() {
                            "/trove.management.v1.ManagementService/ListPlugins" => {
                                api::Plugins::default().encode_to_vec()
                            }
                            "/trove.management.v1.ManagementService/ListRoutes" => RouteList {
                                direct_enabled: true,
                                pools: vec![
                                    api::RoutePool {
                                        id: "pool-a".into(),
                                        ..Default::default()
                                    },
                                    api::RoutePool {
                                        id: "pool-b".into(),
                                        ..Default::default()
                                    },
                                ],
                                nodes: vec![api::RouteNode {
                                    id: "node-1".into(),
                                    enabled: true,
                                    ..Default::default()
                                }],
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            "/trove.management.v1.ManagementService/ListJobs" => {
                                let raw = req.into_body().collect().await.unwrap().to_bytes();
                                let page = JobPage::decode_from_slice(&raw).unwrap();
                                // Identical IDs on different nodes represent independent jobs.
                                let jobs = (0..34)
                                    .map(|index| Job {
                                        command_id: format!("cmd-{index:03}"),
                                        state: match index {
                                            32 => "pending",
                                            33 => "running",
                                            _ => "completed",
                                        }
                                        .into(),
                                        provider_id: "trove.browser".into(),
                                        ..Default::default()
                                    })
                                    .filter(|job| {
                                        page.state.as_ref().is_none_or(|state| state == &job.state)
                                    })
                                    .take(page.limit as usize)
                                    .collect();
                                api::Jobs {
                                    jobs,
                                    ..Default::default()
                                }
                                .encode_to_vec()
                            }
                            "/trove.management.v1.ManagementService/List" => {
                                api::Records::default().encode_to_vec()
                            }
                            _ => {
                                let resp = Response::builder()
                                    .status(404)
                                    .header("content-type", "application/json")
                                    .body(connectrpc::ConnectRpcBody::Full(
                                        bytes::Bytes::from_static(
                                            br#"{"code":"unimplemented","message":"unimplemented"}"#,
                                        )
                                        .into(),
                                    ))
                                    .unwrap();
                                return Ok::<_, Infallible>(resp);
                            }
                        };
                        let resp = Response::builder()
                            .header("content-type", "application/proto")
                            .body(connectrpc::ConnectRpcBody::Full(
                                bytes::Bytes::from(reply_bytes).into(),
                            ))
                            .unwrap();
                        Ok::<_, Infallible>(resp)
                    });
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(tls), svc)
                        .await;
                });
            }
        });

        let client = weft_core::client::Client::peer(
            &format!("https://{addr}"),
            &cert_pem,
            "test-token-for-route-override-1234567890",
        )
        .unwrap();
        let (transport, cfg) = client.connection().unwrap();
        let make_peer = |id: &str, default_route_mode: Option<&str>| RemoteBridgePeer {
            node_id: id.into(),
            label: id.into(),
            workspace_id: "ws-remote".into(),
            parent_item_id: None,
            max_file_bytes: 100 * 1024 * 1024,
            has_scheduler: true,
            default_route_mode: default_route_mode.map(str::to_owned),
            rpc: ManagementServiceClient::new(transport.clone(), cfg.clone()),
        };

        let profile_id = uuid::Uuid::now_v7().to_string();
        let (mut browser_read, browser_write, native_host) =
            spawn_test_profile(&native_dir, origin, &profile_id).await;

        let bridge = host
            .enable_native_browser_bridge(NativeBridgeConfig {
                native_dir: native_dir.clone(),
                extension_origin: origin.into(),
                browser_id: Some(profile_id.clone()),
                local_label: "Local Mac".into(),
                local_destination: Destination {
                    workspace_id: "ws-local".into(),
                    parent_item_id: None,
                    route: RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    },
                    max_file_bytes: 1024 * 1024,
                },
                remotes: vec![
                    make_peer("nas-override-direct", Some("direct")),
                    make_peer("nas-override-pool", Some("pool:pool-b")),
                    make_peer("nas-override-missing", Some("pool:absent")),
                    make_peer("nas-default-none", None),
                ],
                poll_interval: Some(Duration::from_millis(20)),
            })
            .unwrap();

        let state = next_bridge_state_with_connected(&mut browser_read, true).await;
        let nodes = state["state"]["nodes"].as_array().unwrap();
        let jobs = state["state"]["jobs"].as_array().unwrap();
        for node in nodes.iter().filter(|n| n["kind"] == "remote") {
            let active: Vec<_> = jobs
                .iter()
                .filter(|job| job["node_id"] == node["node_id"] && job["state"] != "completed")
                .collect();
            assert_eq!(active.len(), 2);
            assert_eq!(active[0]["command_id"], "cmd-033");
            assert_eq!(active[0]["state"], "running");
            assert_eq!(active[1]["command_id"], "cmd-032");
            assert_eq!(active[1]["state"], "pending");
        }
        let find_default = |node_id: &str| {
            nodes.iter().find(|n| n["node_id"] == node_id).unwrap()["default_route_mode"]
                .as_str()
                .map(str::to_owned)
        };
        assert_eq!(
            find_default("nas-override-direct").as_deref(),
            Some("direct")
        );
        assert_eq!(
            find_default("nas-override-pool").as_deref(),
            Some("pool:pool-b")
        );
        // Unknown mode not in route_modes falls back to project_routes()'s first entry.
        assert_eq!(
            find_default("nas-override-missing").as_deref(),
            Some("pool:pool-a")
        );
        // None preserves existing project_routes() first entry.
        assert_eq!(
            find_default("nas-default-none").as_deref(),
            Some("pool:pool-a")
        );

        bridge.close().await.unwrap();
        client.close().await;
        server_task.abort();
        host.close().await.unwrap();
        drop(browser_write);
        drop(browser_read);
        native_host.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn host_close_drains_retained_native_bridges_and_explicit_close_removes_registry_entries()
    {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let native_dir = dir.path().join("native");
        let origin = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let profile_id = uuid::Uuid::now_v7().to_string();
        let (mut browser_read, browser_write, native_host) =
            spawn_test_profile(&native_dir, origin, &profile_id).await;

        let host = TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("library"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();

        let make_cfg = || NativeBridgeConfig {
            native_dir: native_dir.clone(),
            extension_origin: origin.into(),
            browser_id: Some(profile_id.clone()),
            local_label: "Lifecycle Mac".into(),
            local_destination: Destination {
                workspace_id: "ws-local".into(),
                parent_item_id: None,
                route: RouteChoice {
                    selection: Some(route_choice::Selection::Direct(true)),
                    ..Default::default()
                },
                max_file_bytes: 1024 * 1024,
            },
            remotes: Vec::new(),
            poll_interval: Some(Duration::from_millis(20)),
        };

        // 1) Explicit bridge.close() removes its registry entry so closed bridges never accumulate.
        assert_eq!(host.active_native_bridge_count(), 0);
        let bridge_a = host.enable_native_browser_bridge(make_cfg()).unwrap();
        assert_eq!(host.active_native_bridge_count(), 1);
        let _ = next_bridge_state_with_connected(&mut browser_read, true).await;
        bridge_a.close().await.unwrap();
        let _ = next_bridge_state_with_connected(&mut browser_read, false).await;
        assert_eq!(host.active_native_bridge_count(), 0);

        // 2) Retaining Arc<NativeBridge> while calling TroveHost::close() still cancels and
        //    drains the supervisor cleanly before host close completes.
        let retained_bridge = host.enable_native_browser_bridge(make_cfg()).unwrap();
        assert_eq!(host.active_native_bridge_count(), 1);
        let _ = next_bridge_state_with_connected(&mut browser_read, true).await;

        tokio::time::timeout(Duration::from_secs(5), host.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(host.active_native_bridge_count(), 0);
        let disconnected = next_bridge_state_with_connected(&mut browser_read, false).await;
        assert_eq!(disconnected["state"]["host_connected"], false);

        // 3) Calling close() on the already-drained retained Arc resolves immediately, and
        //    no new bridges can be registered on a closed host.
        tokio::time::timeout(Duration::from_secs(1), retained_bridge.close())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            host.enable_native_browser_bridge(make_cfg()),
            Err(Error::Invalid("host closing"))
        ));

        drop(browser_write);
        drop(browser_read);
        native_host.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn job_action_pause_and_resume_execute_cleanly_on_local_and_remote_nodes() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::{net::UnixListener, sync::Notify};
        use trove_management::api::ManagementServiceExt;
        use weft_core::{ConnectError, client::Client};
        use weft_plugin_host::{Endpoint, Registration};
        use weft_plugin_sdk::{
            Call, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest, PROTOCOL_VERSION,
            Plugin as SdkPlugin, PluginStream, ReadFrame, ReadRequest, Server as SdkServer, Target,
        };

        struct GatedPauseResumePlugin {
            entered: Arc<Notify>,
            gate_first: Arc<AtomicBool>,
        }

        impl SdkPlugin for GatedPauseResumePlugin {
            fn manifest(&self) -> Manifest {
                Manifest {
                    plugin_id: "trove.pause-fixture".into(),
                    artifact: "v1".into(),
                    protocol_version: PROTOCOL_VERSION,
                    capabilities: vec!["discover".into(), "read".into()],
                    ..Default::default()
                }
            }
            async fn discover_stream(
                &self,
                call: Call,
                request: DiscoverRequest,
            ) -> std::result::Result<DiscoveryStream, ConnectError> {
                if self.gate_first.swap(false, Ordering::SeqCst) {
                    self.entered.notify_waiters();
                    let stop = call.cancelled;
                    return Ok(Box::pin(async_stream::try_stream! {
                        stop.cancelled().await;
                        if false {
                            yield DiscoveryFrame::default();
                        }
                    }));
                }
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(Target {
                        id: request.target,
                        display_name: "resumed-file.bin".into(),
                        version: "v1".into(),
                        directory: false,
                        size: Some(11),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                };
                Ok(Box::pin(futures::stream::iter([Ok(frame)])))
            }
            async fn read(
                &self,
                call: Call,
                _request: ReadRequest,
            ) -> std::result::Result<PluginStream, ConnectError> {
                let data = b"resumed-ok!".to_vec();
                Ok(Box::pin(async_stream::try_stream! {
                    yield ReadFrame {
                        invocation: Some(call.invocation.clone()).into(),
                        sequence: 1,
                        offset: 0,
                        data: data.clone(),
                        ..Default::default()
                    };
                    yield ReadFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 2,
                        offset: data.len() as u64,
                        complete: true,
                        ..Default::default()
                    };
                }))
            }
        }

        let dir = tempfile::Builder::new()
            .prefix("pr-")
            .tempdir_in("/tmp")
            .unwrap();
        let make_host = |name: &str| {
            let root = dir.path().join(name);
            async move {
                let host = TroveHost::initialize(crate::Config {
                    files: weft_file_host::Config {
                        data_root: root,
                        log_filter: "warn".into(),
                        ingest: weft_ingest::Config {
                            provider_capacity: Default::default(),
                            lease_ms: 3_000,
                            call_timeout: Duration::from_secs(30),
                            max_staging_bytes: 16 * 1024 * 1024,
                        },
                    },
                    routes: None,
                })
                .await
                .unwrap();
                host.management()
                    .enable_route(api::RouteEnable {
                        node_id: "direct".into(),
                        enabled: true,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                host
            }
        };

        let local_host = make_host("local").await;
        let remote_host = make_host("remote").await;
        let plugin_stop = CancellationToken::new();

        let attach_plugin = |host: &Arc<TroveHost>, sock_name: &str| {
            let sock = dir.path().join(sock_name);
            let entered = Arc::new(Notify::new());
            let gate_first = Arc::new(AtomicBool::new(true));
            let listener = UnixListener::bind(&sock).unwrap();
            let server = SdkServer::new(GatedPauseResumePlugin {
                entered: entered.clone(),
                gate_first,
            })
            .unwrap();
            let task = tokio::spawn(server.serve(listener, plugin_stop.clone()));
            let host = host.clone();
            async move {
                host.management()
                    .register(
                        Registration {
                            plugin_id: "trove.pause-fixture".into(),
                            artifact: "v1".into(),
                            endpoint: Endpoint::DevelopmentSocket(sock),
                            startup_timeout: Duration::from_secs(5),
                            shutdown_timeout: Duration::from_secs(2),
                        },
                        None,
                    )
                    .await
                    .unwrap();
                (entered, task)
            }
        };

        let (local_entered, local_plugin_task) = attach_plugin(&local_host, "local.sock").await;
        let (remote_entered, remote_plugin_task) = attach_plugin(&remote_host, "remote.sock").await;

        // Serve remote_host's ManagementService over authenticated TLS scoped to "ws-remote".
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert_pem = cert.pem();
        let bearer = "p5-native-bridge-pause-resume-token-0123456789abcdef";
        let lan_cfg = weft_core::lan::LanConfig::from_pem(
            cert_pem.as_bytes(),
            signing_key.serialize_pem().as_bytes(),
            bearer,
        )
        .unwrap();
        let remote_router = crate::platform_router_for_workspace(
            remote_host.files().owner(),
            "ws-remote",
            Arc::new(|_| Ok(())),
        );
        let remote_router = Arc::new(
            trove_management::rpc::Rpc::new(remote_host.management(), Arc::new(|_| Ok(())))
                .with_workspace_scope("ws-remote"),
        )
        .register(remote_router);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote_url = format!("https://{}", listener.local_addr().unwrap());
        let remote_stop = weft_core::CancellationToken::new();
        let remote_server = tokio::spawn(weft_core::lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(remote_router),
            remote_stop.clone(),
            lan_cfg,
        ));

        let remote_client = Client::peer(&remote_url, &cert_pem, bearer).unwrap();
        let (remote_transport, remote_cfg) = remote_client.connection().unwrap();
        let remote_rpc = ManagementServiceClient::new(remote_transport, remote_cfg);
        let remote_node_id = remote_host.files().owner().identity().to_owned();
        let local_node_id = local_host.files().owner().identity().to_owned();

        let runtime = BridgeRuntime {
            observations: Default::default(),
            local_node_id: local_node_id.clone(),
            local_label: "Local".into(),
            local_destination: Destination {
                workspace_id: "ws-local".into(),
                parent_item_id: None,
                route: RouteChoice {
                    selection: Some(route_choice::Selection::Direct(true)),
                    ..Default::default()
                },
                max_file_bytes: 1024 * 1024,
            },
            management: local_host.management(),
            remotes: vec![RemoteBridgePeer {
                node_id: remote_node_id.clone(),
                label: "Remote NAS".into(),
                workspace_id: "ws-remote".into(),
                parent_item_id: None,
                max_file_bytes: 1024 * 1024,
                has_scheduler: false,
                default_route_mode: Some("direct".into()),
                rpc: remote_rpc,
            }],
        };

        // 1. Local: create a resumable source/job in ws-local AND another job in ws-other.
        let local_source_id = uuid::Uuid::now_v7().to_string();
        local_host
            .management()
            .store
            .mutate(Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                expected_revision: 0,
                record: Some(Record {
                    revision: 0,
                    value: Some(record::Value::Source(Box::new(Source {
                        id: local_source_id.clone(),
                        workspace_id: "ws-local".into(),
                        provider: "trove.pause-fixture".into(),
                        remote_id: "item:local-1".into(),
                        label: "local-pause".into(),
                        entry_name: "resumed-file".into(),
                        enabled: true,
                        execution_node_id: local_node_id.clone(),
                        ..Default::default()
                    }))),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let other_source_id = uuid::Uuid::now_v7().to_string();
        local_host
            .management()
            .store
            .mutate(Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                expected_revision: 0,
                record: Some(Record {
                    revision: 0,
                    value: Some(record::Value::Source(Box::new(Source {
                        id: other_source_id.clone(),
                        workspace_id: "ws-other".into(),
                        provider: "trove.pause-fixture".into(),
                        remote_id: "item:other-1".into(),
                        label: "other".into(),
                        entry_name: "other-file".into(),
                        enabled: true,
                        execution_node_id: local_node_id.clone(),
                        ..Default::default()
                    }))),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let other_cmd = uuid::Uuid::now_v7().to_string();
        local_host
            .management()
            .submit(Submit {
                command_id: other_cmd.clone(),
                source_id: other_source_id,
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();

        let local_cmd = uuid::Uuid::now_v7().to_string();
        local_host
            .management()
            .submit(Submit {
                command_id: local_cmd.clone(),
                source_id: local_source_id,
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        let _local_exec = local_host
            .management()
            .start(Start {
                command_id: local_cmd.clone(),
                anonymous: true,
                route: Some(RouteChoice {
                    selection: Some(route_choice::Selection::Direct(true)),
                    ..Default::default()
                })
                .into(),
                return_on_admission: true,
                ..Default::default()
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), local_entered.notified())
            .await
            .expect("local job entered gated discover");

        // Workspace isolation: cross-workspace local Pause/Resume must fail closed (NotFound).
        assert!(matches!(
            runtime
                .handle_job_action(&local_node_id, &other_cmd, BridgeJobAction::Pause)
                .await,
            BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                ..
            }
        ));

        // Local Pause -> transitions cleanly to Paused with can_resume=true, can_pause=false.
        let BridgeResult::JobUpdated { job: local_paused } = runtime
            .handle_job_action(&local_node_id, &local_cmd, BridgeJobAction::Pause)
            .await
        else {
            panic!("expected JobUpdated from local Pause");
        };
        assert_eq!(local_paused.state, BridgeJobState::Paused);
        assert!(local_paused.can_resume);
        assert!(!local_paused.can_pause);
        assert_eq!(local_paused.eta_kind, Some(native::BridgeEtaKind::Paused));

        // Local Resume -> transitions cleanly back to active/completed and completes durably.
        let BridgeResult::JobUpdated { job: local_resumed } = runtime
            .handle_job_action(&local_node_id, &local_cmd, BridgeJobAction::Resume)
            .await
        else {
            panic!("expected JobUpdated from local Resume");
        };
        assert!(
            matches!(
                local_resumed.state,
                BridgeJobState::Pending | BridgeJobState::Running | BridgeJobState::Completed
            ),
            "unexpected state after local Resume: {:?}",
            local_resumed.state
        );
        let local_done = local_host
            .management()
            .wait_in_workspace(&local_cmd, Some("ws-local"))
            .await
            .unwrap();
        assert_eq!(local_done.state, "completed");

        // 2. Remote: start a real remote job, then Pause and Resume through BridgeRuntime over TLS.
        let remote_source_id = uuid::Uuid::now_v7().to_string();
        remote_host
            .management()
            .store
            .mutate(Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                expected_revision: 0,
                record: Some(Record {
                    revision: 0,
                    value: Some(record::Value::Source(Box::new(Source {
                        id: remote_source_id.clone(),
                        workspace_id: "ws-remote".into(),
                        provider: "trove.pause-fixture".into(),
                        remote_id: "item:remote-1".into(),
                        label: "remote".into(),
                        entry_name: "remote-resumed-file".into(),
                        enabled: true,
                        execution_node_id: remote_node_id.clone(),
                        ..Default::default()
                    }))),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let remote_cmd = uuid::Uuid::now_v7().to_string();
        remote_host
            .management()
            .submit(Submit {
                command_id: remote_cmd.clone(),
                source_id: remote_source_id,
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        let _remote_exec = remote_host
            .management()
            .start(Start {
                command_id: remote_cmd.clone(),
                anonymous: true,
                route: Some(RouteChoice {
                    selection: Some(route_choice::Selection::Direct(true)),
                    ..Default::default()
                })
                .into(),
                return_on_admission: true,
                ..Default::default()
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), remote_entered.notified())
            .await
            .expect("remote job entered gated discover");

        let BridgeResult::JobUpdated { job: remote_paused } = runtime
            .handle_job_action(&remote_node_id, &remote_cmd, BridgeJobAction::Pause)
            .await
        else {
            panic!("expected JobUpdated from remote Pause");
        };
        assert_eq!(remote_paused.state, BridgeJobState::Paused);
        assert!(remote_paused.can_resume);
        assert!(!remote_paused.can_pause);

        let BridgeResult::JobUpdated {
            job: remote_resumed,
        } = runtime
            .handle_job_action(&remote_node_id, &remote_cmd, BridgeJobAction::Resume)
            .await
        else {
            panic!("expected JobUpdated from remote Resume");
        };
        assert!(
            matches!(
                remote_resumed.state,
                BridgeJobState::Pending | BridgeJobState::Running | BridgeJobState::Completed
            ),
            "unexpected state after remote Resume: {:?}",
            remote_resumed.state
        );
        let remote_done = remote_host
            .management()
            .wait_in_workspace(&remote_cmd, Some("ws-remote"))
            .await
            .unwrap();
        assert_eq!(remote_done.state, "completed");

        drop(runtime);
        remote_client.close().await;
        remote_stop.cancel();
        let _ = remote_server.await;
        plugin_stop.cancel();
        let _ = local_plugin_task.await;
        let _ = remote_plugin_task.await;
        remote_host.close().await.unwrap();
        local_host.close().await.unwrap();
    }

    #[tokio::test]
    async fn empty_or_whitespace_bridge_workspace_is_rejected_fail_closed() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let host = TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("library"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();

        let local_node_id = host.files().owner().identity().to_owned();

        // Seed a source and pending job inside a distinct workspace `ws-secret`.
        let secret_source_id = uuid::Uuid::now_v7().to_string();
        host.management()
            .store
            .mutate(Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                record: Some(Record {
                    value: Some(record::Value::Source(Box::new(Source {
                        id: secret_source_id.clone(),
                        workspace_id: "ws-secret".into(),
                        provider: "trove.site-alpha".into(),
                        remote_id: "secret:1".into(),
                        label: "Secret".into(),
                        entry_name: "secret-1".into(),
                        enabled: true,
                        execution_node_id: local_node_id.clone(),
                        ..Default::default()
                    }))),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let secret_cmd = uuid::Uuid::now_v7().to_string();
        host.management()
            .submit(Submit {
                command_id: secret_cmd.clone(),
                source_id: secret_source_id,
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();

        // 1. Public `enable_native_browser_bridge` MUST reject empty, whitespace-only, or padded
        //    local workspace IDs fail-closed.
        let extension_origin = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        for bad_ws in ["", "   ", "\t\n", " ws-secret", "ws-secret "] {
            let err = host
                .enable_native_browser_bridge(NativeBridgeConfig {
                    native_dir: dir.path().join("native"),
                    extension_origin: extension_origin.into(),
                    browser_id: None,
                    local_label: "Local".into(),
                    local_destination: Destination {
                        workspace_id: bad_ws.into(),
                        parent_item_id: None,
                        max_file_bytes: 1024 * 1024,
                        route: RouteChoice {
                            selection: Some(route_choice::Selection::Direct(true)),
                            ..Default::default()
                        },
                    },
                    remotes: Vec::new(),
                    poll_interval: None,
                })
                .err()
                .unwrap_or_else(|| {
                    panic!("expected invalid workspace `{bad_ws:?}` to be rejected")
                });
            assert!(
                matches!(err, Error::Invalid(_)),
                "expected Error::Invalid for `{bad_ws:?}`, got {err:?}"
            );
        }

        // 2. Public `enable_native_browser_bridge` MUST also reject empty/whitespace remote workspace IDs.
        let (transport, cfg) = weft_core::client::Client::direct(host.files().owner())
            .connection()
            .unwrap_or_else(|| {
                let dummy = weft_core::client::Client::unix("/tmp/unused-bridge-ws-test.sock")
                    .expect("dummy unix client");
                dummy.connection().expect("unix connection")
            });
        for bad_remote_ws in ["", "   "] {
            let err = host
                .enable_native_browser_bridge(NativeBridgeConfig {
                    native_dir: dir.path().join("native"),
                    extension_origin: extension_origin.into(),
                    browser_id: None,
                    local_label: "Local".into(),
                    local_destination: Destination {
                        workspace_id: "ws-local".into(),
                        parent_item_id: None,
                        max_file_bytes: 1024 * 1024,
                        route: RouteChoice {
                            selection: Some(route_choice::Selection::Direct(true)),
                            ..Default::default()
                        },
                    },
                    remotes: vec![RemoteBridgePeer {
                        node_id: "remote-node-1".into(),
                        label: "Remote".into(),
                        workspace_id: bad_remote_ws.into(),
                        parent_item_id: None,
                        max_file_bytes: 1024 * 1024,
                        default_route_mode: None,
                        has_scheduler: false,
                        rpc: ManagementServiceClient::new(transport.clone(), cfg.clone()),
                    }],
                    poll_interval: None,
                })
                .err()
                .unwrap_or_else(|| {
                    panic!("expected invalid remote workspace `{bad_remote_ws:?}` to be rejected")
                });
            assert!(matches!(err, Error::Invalid(_)));
        }

        // 3. Defense-in-depth: even a directly constructed BridgeRuntime with empty/whitespace
        //    workspace_id MUST NEVER enumerate, read, or mutate jobs in `ws-secret`.
        for bad_ws in ["", "   "] {
            let runtime = BridgeRuntime {
                observations: Default::default(),
                local_node_id: local_node_id.clone(),
                local_label: "Local".into(),
                local_destination: Destination {
                    workspace_id: bad_ws.into(),
                    parent_item_id: None,
                    max_file_bytes: 1024 * 1024,
                    route: RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    },
                },
                management: host.management(),
                remotes: Vec::new(),
            };
            let snap = runtime.collect_snapshot().await;
            assert!(
                snap.jobs.is_empty(),
                "empty/whitespace bridge workspace `{bad_ws:?}` must not leak jobs from other workspaces"
            );
            assert!(matches!(
                runtime.get_job(&local_node_id, &secret_cmd).await,
                BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    ..
                }
            ));
            for action in [
                BridgeJobAction::Pause,
                BridgeJobAction::Resume,
                BridgeJobAction::Cancel,
            ] {
                assert!(matches!(
                    runtime
                        .handle_job_action(&local_node_id, &secret_cmd, action)
                        .await,
                    BridgeResult::Error {
                        code: BridgeErrorCode::InvalidRequest,
                        ..
                    }
                ));
            }
        }

        // Confirm `ws-secret` job was completely untouched!
        let intact = host
            .management()
            .job_in_workspace(&secret_cmd, Some("ws-secret"))
            .await
            .unwrap();
        assert_eq!(intact.state, "pending");
        assert!(!intact.paused_by_user);

        host.close().await.unwrap();
    }
}
