//! Production Native Messaging Bridge controller wiring `TroveHost` (local `Management`
//! and paired remote `ManagementServiceClient`s) to `trove_browser_helper::native::Client`
//! (`run_bridge_session` = atomic `publish_bridge_state` + `serve_bridge_requests`).

use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use trove_browser_contract::unix_ms;
use trove_browser_helper::native::{
    self, BridgeAction, BridgeErrorCode, BridgeJobAction, BridgeJobState, BridgeJobStatus,
    BridgeNode, BridgeNodeKind, BridgePluginCapability, BridgeReadyAccount, BridgeRequestFrame,
    BridgeResponseFrame, BridgeResponseKind, BridgeResult, BridgeStateSnapshot,
    BridgeSubscriptionEntry, CatalogDedupResult, InitialWindow, SubscriptionState, TagMatchMode,
    evaluate_subscription_eligibility,
};
use trove_core::library::catalog::{
    ExternalId, IncludeTagMode, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters,
    SubscriptionInitialWindow, SubscriptionKind, SubscriptionRoute, SubscriptionVideoQuality,
};
use trove_management::{
    Management,
    api::{
        self, AccountKey, CapturedFileInput, Empty, EnsureSubscriptionRequest, Job, JobKey,
        JobPage, ListSubscriptionsRequest, ManagementServiceClient, Mutation, Page, Plugin,
        ProviderSchedulingCapability, Record, RemoteKey, RouteChoice, RouteList,
        SetSubscriptionEnabledRequest, Source, Start, Submit, SubscriptionCapabilities,
        SubscriptionCapabilitiesRequest, SubscriptionKey, UpdateSubscriptionRequest, record,
        route_choice,
    },
};
use weft_core::transport::Transport;

use super::{Destination, dispatch};
use crate::{Completion, Error, Result, TroveHost};

const STATE_POLL_INTERVAL: Duration = Duration::from_secs(2);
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
    pub rpc: ManagementServiceClient<Transport>,
}

/// Configuration for attaching `TroveHost` to a Chrome profile's Native Messaging bridge.
#[derive(Clone)]
pub struct NativeBridgeConfig {
    pub native_dir: PathBuf,
    pub extension_origin: String,
    pub browser_id: String,
    pub local_label: String,
    pub local_destination: Destination,
    pub remotes: Vec<RemoteBridgePeer>,
}

/// Live owner of the production Native Bridge session (`publish_bridge_state` +
/// `serve_bridge_requests`). Cancelling or closing cleanly drains both UDS tasks.
pub struct NativeBridge {
    stop: CancellationToken,
    done: Completion,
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
    /// Attach this Host (local `Management` + any paired remote `ManagementServiceClient`s)
    /// to the Chrome Native Messaging bridge for `config.browser_id`, serving live node state,
    /// job status, capture dispatch, Catalog dedup queries, and remote subscriptions.
    pub fn enable_native_browser_bridge(
        &self,
        config: NativeBridgeConfig,
    ) -> Result<Arc<NativeBridge>> {
        let client = native::Client::new(native::Config {
            directory: config.native_dir.clone(),
            extension_origin: config.extension_origin.clone(),
        })
        .map_err(|_| Error::Invalid("invalid native browser bridge configuration"))?;
        let local_node_id = self.files.owner().identity().to_owned();
        let management = self.management.clone();
        let stop = CancellationToken::new();
        let task_stop = stop.clone();

        let runtime = Arc::new(BridgeRuntime {
            local_node_id,
            local_label: config.local_label,
            local_destination: config.local_destination,
            management,
            remotes: config.remotes,
        });
        let browser_id = config.browser_id;

        let task = tokio::spawn(async move {
            let initial = runtime.collect_snapshot().await;
            let (state_tx, mut state_rx) = watch::channel(initial);
            let poll_runtime = runtime.clone();
            let poll_stop = task_stop.clone();
            let poll_tx = state_tx.clone();
            let poller = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = poll_stop.cancelled() => return,
                        _ = tokio::time::sleep(STATE_POLL_INTERVAL) => {
                            let snap = poll_runtime.collect_snapshot().await;
                            let _ = poll_tx.send_replace(snap);
                        }
                    }
                }
            });

            let handle_runtime = runtime.clone();
            let refresh_tx = state_tx.clone();
            let session_res = client
                .run_bridge_session(
                    &browser_id,
                    &mut state_rx,
                    move |request| {
                        let rt = handle_runtime.clone();
                        let tx = refresh_tx.clone();
                        async move {
                            let response = rt.handle_request(request).await;
                            let snap = rt.collect_snapshot().await;
                            let _ = tx.send_replace(snap);
                            response
                        }
                    },
                    &task_stop,
                )
                .await
                .map_err(|_| Error::Invalid("native browser bridge session failed"));

            task_stop.cancel();
            let _ = poller.await;
            session_res
        });

        Ok(Arc::new(NativeBridge {
            stop,
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
        }))
    }
}

struct BridgeRuntime {
    local_node_id: String,
    local_label: String,
    local_destination: Destination,
    management: Arc<Management>,
    remotes: Vec<RemoteBridgePeer>,
}

impl BridgeRuntime {
    async fn collect_snapshot(&self) -> BridgeStateSnapshot {
        let mut nodes = Vec::with_capacity(1 + self.remotes.len());
        let mut jobs = Vec::new();
        let now_ms = unix_ms().unwrap_or(0);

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
        if let Ok(local_jobs) = self
            .management
            .jobs(JobPage {
                limit: 32,
                ..Default::default()
            })
            .await
        {
            for job in local_jobs.jobs {
                jobs.push(project_job(&self.local_node_id, &job, now_ms));
            }
        }

        // Paired remote node projections over live ManagementServiceClient RPCs
        // (including W2-S `GetSubscriptionCapabilities` for authoritative scheduling readiness).
        for remote in &self.remotes {
            let polled = self.poll_remote(remote).await;
            let (route_modes, default_route_mode) = project_routes(polled.routes.as_ref());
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
                jobs.push(project_job(&remote.node_id, &job, now_ms));
            }
        }

        jobs.truncate(native::MAX_BRIDGE_JOBS);
        BridgeStateSnapshot {
            host_connected: true,
            nodes,
            preferences: Default::default(),
            jobs,
        }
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
        let jobs = tokio::time::timeout(
            RPC_TIMEOUT,
            remote.rpc.list_jobs(JobPage {
                limit: 32,
                ..Default::default()
            }),
        )
        .await
        .ok()
        .and_then(|r| r.ok())
        .map(|j| j.into_owned().jobs)
        .unwrap_or_default();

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

    async fn handle_request(&self, request: BridgeRequestFrame) -> BridgeResponseFrame {
        let req_id = request.request_id.clone();
        let result = match request.action {
            BridgeAction::SubmitCapture {
                target_node_id,
                route_mode,
                capture,
            } => {
                self.handle_submit_capture(&target_node_id, route_mode.as_deref(), *capture)
                    .await
            }
            BridgeAction::CheckCatalogDedup {
                target_node_id,
                provider,
                work_external_ids,
                media_external_ids,
            } => {
                self.handle_catalog_dedup(
                    &target_node_id,
                    &provider,
                    work_external_ids,
                    media_external_ids,
                )
                .await
            }
            BridgeAction::JobAction {
                node_id,
                command_id,
                job_action,
            } => {
                self.handle_job_action(&node_id, &command_id, job_action)
                    .await
            }
            BridgeAction::QuerySubscription {
                target_node_id,
                provider,
                canonical_creator_id,
            } => {
                self.handle_query_subscription(
                    target_node_id.as_deref(),
                    &provider,
                    &canonical_creator_id,
                )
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
                self.handle_create_subscription(
                    &target_node_id,
                    &provider,
                    &canonical_creator_id,
                    display_name.as_deref(),
                    account_id.as_deref(),
                    initial_window,
                    include_tags,
                    include_tag_mode,
                    video_quality,
                )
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
                self.handle_update_subscription(
                    &target_node_id,
                    &subscription_id,
                    &expected_revision,
                    include_tags,
                    include_tag_mode,
                    enabled,
                    video_quality,
                )
                .await
            }
            _ => BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            },
        };
        BridgeResponseFrame {
            version: 1,
            kind: BridgeResponseKind::BridgeResponse,
            request_id: req_id,
            result,
        }
    }

    async fn handle_submit_capture(
        &self,
        target_node_id: &str,
        route_mode: Option<&str>,
        capture: trove_browser_contract::Capture,
    ) -> BridgeResult {
        let now = match unix_ms() {
            Ok(now) => now,
            Err(_) => {
                return BridgeResult::Error {
                    code: BridgeErrorCode::Failed,
                    block_reason: None,
                };
            }
        };
        let capture_id = capture.capture_id.clone();

        if target_node_id == self.local_node_id {
            let plugins = plugin_map(&self.management.plugins().await.plugins);
            let planned = match dispatch::plan_capture(&capture, &plugins, now) {
                Ok(items) => items,
                Err(_) => {
                    return BridgeResult::Error {
                        code: BridgeErrorCode::InvalidRequest,
                        block_reason: None,
                    };
                }
            };
            let route = route_choice_from_mode(route_mode, &self.local_destination.route);
            let mut primary_command = None;
            let mut dispatched_commands: Vec<String> = Vec::new();
            let mut executions: Vec<trove_management::Execution> = Vec::new();
            for item in planned {
                let command_id = uuid::Uuid::now_v7().to_string();
                let Ok(source) = self
                    .ensure_local_source(&item.plugin_id, &item.remote_id, &item.display_name)
                    .await
                else {
                    for cmd in &dispatched_commands {
                        let _ = self.management.cancel(cmd).await;
                    }
                    for exec in executions {
                        let _ = exec.wait().await;
                    }
                    return BridgeResult::Error {
                        code: BridgeErrorCode::Failed,
                        block_reason: None,
                    };
                };
                if self
                    .management
                    .submit(Submit {
                        start: Some(false),
                        command_id: command_id.clone(),
                        source_id: source.id,
                        artifact: item.artifact,
                        max_file_bytes: self.local_destination.max_file_bytes,
                        ..Default::default()
                    })
                    .await
                    .is_err()
                {
                    for cmd in &dispatched_commands {
                        let _ = self.management.cancel(cmd).await;
                    }
                    for exec in executions {
                        let _ = exec.wait().await;
                    }
                    return BridgeResult::Error {
                        code: BridgeErrorCode::Failed,
                        block_reason: None,
                    };
                }
                dispatched_commands.push(command_id.clone());
                match self
                    .management
                    .start(Start {
                        command_id: command_id.clone(),
                        anonymous: true,
                        route: Some(route.clone()).into(),
                        captured_file: Some(CapturedFileInput {
                            capture_v1_json: item.capture_bytes,
                            media_id: item.remote_id,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .await
                {
                    Ok(exec) => {
                        primary_command.get_or_insert(command_id);
                        executions.push(exec);
                    }
                    Err(_) => {
                        for cmd in &dispatched_commands {
                            let _ = self.management.cancel(cmd).await;
                        }
                        for exec in executions {
                            let _ = exec.wait().await;
                        }
                        return BridgeResult::Error {
                            code: BridgeErrorCode::Failed,
                            block_reason: None,
                        };
                    }
                }
            }
            tokio::spawn(async move {
                for exec in executions {
                    let _ = exec.wait().await;
                }
            });
            return BridgeResult::CaptureSubmitted {
                target_node_id: target_node_id.to_owned(),
                command_id: primary_command.unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
                capture_id,
            };
        }

        let Some(remote) = self.remotes.iter().find(|r| r.node_id == target_node_id) else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            };
        };
        let Ok(Ok(plugins_msg)) =
            tokio::time::timeout(RPC_TIMEOUT, remote.rpc.list_plugins(Empty::default())).await
        else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NodeOffline,
                block_reason: None,
            };
        };
        let plugins = plugin_map(&plugins_msg.into_owned().plugins);
        let planned = match dispatch::plan_capture(&capture, &plugins, now) {
            Ok(items) => items,
            Err(_) => {
                return BridgeResult::Error {
                    code: BridgeErrorCode::InvalidRequest,
                    block_reason: None,
                };
            }
        };
        let route = route_choice_from_mode(
            route_mode,
            &RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            },
        );
        let mut primary_command = None;
        for item in planned {
            let command_id = uuid::Uuid::now_v7().to_string();
            let Ok(source) = self
                .ensure_remote_source(remote, &item.plugin_id, &item.remote_id, &item.display_name)
                .await
            else {
                return BridgeResult::Error {
                    code: BridgeErrorCode::Failed,
                    block_reason: None,
                };
            };
            let submitted = tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.submit_job(Submit {
                    start: Some(false),
                    command_id: command_id.clone(),
                    source_id: source.id,
                    artifact: item.artifact,
                    max_file_bytes: remote.max_file_bytes,
                    ..Default::default()
                }),
            )
            .await;
            if !matches!(submitted, Ok(Ok(_))) {
                return BridgeResult::Error {
                    code: BridgeErrorCode::Failed,
                    block_reason: None,
                };
            }
            let started = tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.start_job(Start {
                    command_id: command_id.clone(),
                    anonymous: true,
                    return_on_admission: true,
                    route: Some(route.clone()).into(),
                    captured_file: Some(CapturedFileInput {
                        capture_v1_json: item.capture_bytes,
                        media_id: item.remote_id,
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                }),
            )
            .await;
            if !matches!(started, Ok(Ok(_))) {
                let _ = tokio::time::timeout(
                    RPC_TIMEOUT,
                    remote.rpc.cancel_job(JobKey {
                        command_id,
                        ..Default::default()
                    }),
                )
                .await;
                return BridgeResult::Error {
                    code: BridgeErrorCode::Failed,
                    block_reason: None,
                };
            }
            primary_command.get_or_insert(command_id);
        }
        BridgeResult::CaptureSubmitted {
            target_node_id: target_node_id.to_owned(),
            command_id: primary_command.unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
            capture_id,
        }
    }

    async fn handle_catalog_dedup(
        &self,
        target_node_id: &str,
        provider: &str,
        work_external_ids: Vec<String>,
        media_external_ids: Vec<String>,
    ) -> BridgeResult {
        let mut existing_work_ids = Vec::new();
        let mut existing_media_ids = Vec::new();
        if target_node_id == self.local_node_id {
            for id in work_external_ids {
                if self
                    .management
                    .store
                    .lookup_remote(RemoteKey {
                        kind: "source".into(),
                        provider: provider.into(),
                        workspace_id: self.local_destination.workspace_id.clone(),
                        remote_id: id.clone(),
                        ..Default::default()
                    })
                    .await
                    .is_ok()
                {
                    existing_work_ids.push(id);
                }
            }
            for id in media_external_ids {
                if self
                    .management
                    .store
                    .lookup_remote(RemoteKey {
                        kind: "source".into(),
                        provider: provider.into(),
                        workspace_id: self.local_destination.workspace_id.clone(),
                        remote_id: id.clone(),
                        ..Default::default()
                    })
                    .await
                    .is_ok()
                {
                    existing_media_ids.push(id);
                }
            }
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == target_node_id) {
            for id in work_external_ids {
                if matches!(
                    tokio::time::timeout(
                        RPC_TIMEOUT,
                        remote.rpc.lookup_remote(RemoteKey {
                            kind: "source".into(),
                            provider: provider.into(),
                            workspace_id: remote.workspace_id.clone(),
                            remote_id: id.clone(),
                            ..Default::default()
                        })
                    )
                    .await,
                    Ok(Ok(_))
                ) {
                    existing_work_ids.push(id);
                }
            }
            for id in media_external_ids {
                if matches!(
                    tokio::time::timeout(
                        RPC_TIMEOUT,
                        remote.rpc.lookup_remote(RemoteKey {
                            kind: "source".into(),
                            provider: provider.into(),
                            workspace_id: remote.workspace_id.clone(),
                            remote_id: id.clone(),
                            ..Default::default()
                        })
                    )
                    .await,
                    Ok(Ok(_))
                ) {
                    existing_media_ids.push(id);
                }
            }
        } else {
            return BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            };
        }

        BridgeResult::CatalogDedup {
            dedup: CatalogDedupResult {
                target_node_id: target_node_id.to_owned(),
                provider: provider.to_owned(),
                existing_work_ids,
                existing_media_ids,
            },
        }
    }

    async fn handle_job_action(
        &self,
        node_id: &str,
        command_id: &str,
        action: BridgeJobAction,
    ) -> BridgeResult {
        if action != BridgeJobAction::Cancel {
            return BridgeResult::Error {
                code: BridgeErrorCode::InvalidRequest,
                block_reason: None,
            };
        }
        let now = unix_ms().unwrap_or(0);
        if node_id == self.local_node_id {
            match self.management.cancel(command_id).await {
                Ok(job) => BridgeResult::JobUpdated {
                    job: project_job(node_id, &job, now),
                },
                Err(_) => BridgeResult::Error {
                    code: BridgeErrorCode::Failed,
                    block_reason: None,
                },
            }
        } else if let Some(remote) = self.remotes.iter().find(|r| r.node_id == node_id) {
            match tokio::time::timeout(
                RPC_TIMEOUT,
                remote.rpc.cancel_job(JobKey {
                    command_id: command_id.to_owned(),
                    ..Default::default()
                }),
            )
            .await
            {
                Ok(Ok(job)) => BridgeResult::JobUpdated {
                    job: project_job(node_id, &job.into_owned(), now),
                },
                _ => BridgeResult::Error {
                    code: BridgeErrorCode::Failed,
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

    async fn ensure_local_source(
        &self,
        plugin_id: &str,
        remote_id: &str,
        display_name: &str,
    ) -> Result<Source> {
        let key = RemoteKey {
            kind: "source".into(),
            provider: plugin_id.into(),
            workspace_id: self.local_destination.workspace_id.clone(),
            remote_id: remote_id.into(),
            ..Default::default()
        };
        match self.management.store.lookup_remote(key).await {
            Ok(rec) => match rec.value {
                Some(record::Value::Source(s)) => Ok(*s),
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
                self.management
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
                Ok(source)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn ensure_remote_source(
        &self,
        remote: &RemoteBridgePeer,
        plugin_id: &str,
        remote_id: &str,
        display_name: &str,
    ) -> Result<Source> {
        let key = RemoteKey {
            kind: "source".into(),
            provider: plugin_id.into(),
            workspace_id: remote.workspace_id.clone(),
            remote_id: remote_id.into(),
            ..Default::default()
        };
        match tokio::time::timeout(RPC_TIMEOUT, remote.rpc.lookup_remote(key)).await {
            Ok(Ok(rec)) => match rec.into_owned().value {
                Some(record::Value::Source(s)) => Ok(*s),
                _ => Err(trove_management::Error::Schema.into()),
            },
            _ => {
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
                let _ = tokio::time::timeout(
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
                .map_err(|_| Error::Invalid("remote source mutation timed out"))??;
                Ok(source)
            }
        }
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

fn project_job(node_id: &str, job: &Job, now_ms: u64) -> BridgeJobStatus {
    let state = match job.state.as_str() {
        "pending" => BridgeJobState::Pending,
        "running" => BridgeJobState::Running,
        "completed" => BridgeJobState::Completed,
        "cancelled" => BridgeJobState::Cancelled,
        "paused" => BridgeJobState::Paused,
        _ => BridgeJobState::Failed,
    };
    let active = matches!(state, BridgeJobState::Pending | BridgeJobState::Running);
    let percent = if state == BridgeJobState::Completed {
        Some(100)
    } else {
        job.published_files
            .saturating_mul(100)
            .checked_div(job.targets)
            .map(|p| p.min(100) as u8)
    };
    BridgeJobStatus {
        command_id: job.command_id.clone(),
        node_id: node_id.to_owned(),
        provider: "trove.browser".into(),
        title: job.source_id.clone(),
        state,
        phase: job.state.clone(),
        percent,
        bytes_done: job.published_bytes,
        bytes_total: None,
        speed_bps: None,
        items_done: job.published_files.min(u32::MAX as u64) as u32,
        items_total: job.targets.min(u32::MAX as u64) as u32,
        error_code: job.failure_kind.clone(),
        can_retry: false,
        can_cancel: active,
        local_date_type_path: None,
        updated_at_ms: now_ms,
    }
}

struct PolledRemote {
    online: bool,
    plugins: Vec<Plugin>,
    routes: Option<RouteList>,
    capabilities: Option<SubscriptionCapabilities>,
    accounts: Vec<BridgeReadyAccount>,
    jobs: Vec<Job>,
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
                browser_id: browser_id.clone(),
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
}
