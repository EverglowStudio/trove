//! Native-only live `ManagementOpsDriver` bridging `SubscriptionOps`, `RouteOps`, and
//! `ActivitySession` to `trove_management::Management` (local direct) or
//! `trove_management::api::ManagementServiceClient<Transport>` (Connect IPC / remote HTTPS).

#![cfg(not(target_arch = "wasm32"))]

use crate::{
    error::UiError,
    management_ops::{
        ActivityIntent, ActivityReply, ActivitySession, ActivitySnapshot, ActivityWork,
        BatchResultEntry, BatchResultOutcome, BatchResultsSummary, EffectiveRouteDisplay,
        EffectiveRouteSource, JobObservationKey, JobProgressView, JobRowState, JobTargetRowState,
        ObservationLifecycleStatus, ObservationWatermark, ObservedJobState,
        PaidSyncApplyReceiptState, PaidSyncItemStatus, PaidSyncPreviewItemState,
        PaidSyncPreviewState, PaidSyncReconcileItemState, PaidSyncReconcileOutcome,
        ProviderAccountOption, ProviderGroupState, ResultsCoverage, RouteCatalogSnapshot,
        RouteChoiceValue, RouteNodeDisplay, RouteOps, RouteOpsIntent, RouteOpsReply,
        RouteOpsSnapshot, RouteOpsWork, RoutePoolDisplay, RouteSubscriptionDisplay, RunNowState,
        SettledRunSummary, StageMeterView, SubscriptionOps, SubscriptionOpsIntent,
        SubscriptionOpsReply, SubscriptionOpsSnapshot, SubscriptionOpsWork, SubscriptionRowState,
        TotalKind, WaitingReason, mask_route_subscription_label,
    },
};
use rust_runtime::{BoxFuture, CancellationToken, TaskHandle};
use rust_state::{ActorError, BoxStream, Engine, Published};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
use trove_core::library::{
    ItemQueryScope, Library,
    catalog::{
        SubscriptionDraft,
        search::{ResolvedSearchHit, SearchField, SearchHit, SearchKind, SearchMatch},
    },
    views::ProviderManifestMetadata,
};
use trove_management::api::{
    self, ApplyPaidSubscriptionSyncReceipt, ApplyPaidSubscriptionSyncRequest, DurableJobState,
    EnsureSubscriptionRequest, Job, JobKey, JobPage, JobProgress, JobResult, JobResults,
    JobResultsSummary, JobTarget, JobTargetFilter, ListJobTargetsRequest,
    ListSubscriptionProviderGroupsRequest, ListSubscriptionsRequest, ManagementServiceClient,
    MappingPage, PaidSubscriptionPreview, PaidSubscriptionPreviewRequest,
    ProgressObservationStatus, ProgressWaitingReason, RouteChoice, RouteEnable, RouteImport,
    RouteList, RoutePool, RouteRefresh, RouteSubscribe, RunSubscriptionNowReceipt,
    RunSubscriptionNowRequest, SetSubscriptionEnabledRequest, StageMetering, SubscriptionEntry,
    SubscriptionHistoryRequest, SubscriptionKey, SubscriptionLastRun, SubscriptionProviderGroup,
    TaskPhase, TaskState, TaskTotalKind, TaskUnit, UpdateSubscriptionRequest, route_choice,
};
use weft_core::{ConnectError, transport::Transport};

/// Unified async backend trait abstracting direct `Arc<Management>` and Connect RPC clients.
pub trait ManagementBackend: Send + Sync + 'static {
    fn list_provider_groups(
        &self,
        req: ListSubscriptionProviderGroupsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>>;

    fn list_subscriptions(
        &self,
        req: ListSubscriptionsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>>;

    fn ensure_subscription(
        &self,
        req: EnsureSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>>;

    fn update_subscription(
        &self,
        req: UpdateSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>>;

    fn set_subscription_enabled(
        &self,
        req: SetSubscriptionEnabledRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>>;

    fn run_subscription_now(
        &self,
        req: RunSubscriptionNowRequest,
    ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>>;

    fn preview_paid_subscriptions(
        &self,
        req: PaidSubscriptionPreviewRequest,
    ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>>;

    fn apply_paid_subscription_sync(
        &self,
        req: ApplyPaidSubscriptionSyncRequest,
    ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>>;

    fn list_subscription_runs(
        &self,
        req: SubscriptionHistoryRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>>;

    fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>>;
    fn enable_route(&self, req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>>;
    fn put_route_pool(&self, req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>>;
    fn import_routes(&self, req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>>;
    fn subscribe_routes(&self, req: RouteSubscribe) -> BoxFuture<'_, Result<(), ConnectError>>;
    fn refresh_routes(&self, req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>>;

    fn list_jobs(&self, req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>>;
    fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>>;
    fn pause_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>>;
    fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>>;
    fn list_job_targets(
        &self,
        req: ListJobTargetsRequest,
    ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>>;
    fn list_job_results(
        &self,
        req: MappingPage,
    ) -> BoxFuture<'_, Result<JobResults, ConnectError>>;

    /// Open a live progress stream for one `(workspace_id, run_command_id)`.
    fn watch_job_progress(
        &self,
        req: JobKey,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>;
}

#[cfg(unix)]
fn mgmt_err(err: trove_management::Error, op: &'static str) -> ConnectError {
    trove_management::Failure::record(err, op).connect_error()
}

#[cfg(unix)]
impl ManagementBackend for Arc<trove_management::Management> {
    fn list_provider_groups(
        &self,
        req: ListSubscriptionProviderGroupsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .list_subscription_provider_groups(req)
                .await
                .map_err(|e| mgmt_err(e, "list_provider_groups"))
        })
    }

    fn list_subscriptions(
        &self,
        req: ListSubscriptionsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .list_subscriptions(req)
                .await
                .map_err(|e| mgmt_err(e, "list_subscriptions"))
        })
    }

    fn ensure_subscription(
        &self,
        req: EnsureSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .ensure_subscription(req)
                .await
                .map_err(|e| mgmt_err(e, "ensure_subscription"))
        })
    }

    fn update_subscription(
        &self,
        req: UpdateSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .update_subscription(req)
                .await
                .map_err(|e| mgmt_err(e, "update_subscription"))
        })
    }

    fn set_subscription_enabled(
        &self,
        req: SetSubscriptionEnabledRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .set_subscription_enabled(req)
                .await
                .map_err(|e| mgmt_err(e, "set_subscription_enabled"))
        })
    }

    fn run_subscription_now(
        &self,
        req: RunSubscriptionNowRequest,
    ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .run_subscription_now(req)
                .await
                .map_err(|e| mgmt_err(e, "run_subscription_now"))
        })
    }

    fn preview_paid_subscriptions(
        &self,
        req: PaidSubscriptionPreviewRequest,
    ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .preview_paid_subscriptions(req)
                .await
                .map_err(|e| mgmt_err(e, "preview_paid_subscriptions"))
        })
    }

    fn apply_paid_subscription_sync(
        &self,
        req: ApplyPaidSubscriptionSyncRequest,
    ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .apply_paid_subscription_sync(req)
                .await
                .map_err(|e| mgmt_err(e, "apply_paid_subscription_sync"))
        })
    }

    fn list_subscription_runs(
        &self,
        req: SubscriptionHistoryRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .list_subscription_runs(req)
                .await
                .map_err(|e| mgmt_err(e, "list_subscription_runs"))
        })
    }

    fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .routes()
                .await
                .map_err(|e| mgmt_err(e, "list_routes"))
        })
    }

    fn enable_route(&self, req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .enable_route(req)
                .await
                .map_err(|e| mgmt_err(e, "enable_route"))
        })
    }

    fn put_route_pool(&self, req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .put_route_pool(req)
                .await
                .map_err(|e| mgmt_err(e, "put_route_pool"))
        })
    }

    fn import_routes(&self, req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .import_routes(req)
                .await
                .map_err(|e| mgmt_err(e, "import_routes"))
        })
    }

    fn subscribe_routes(&self, req: RouteSubscribe) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .subscribe_routes(req)
                .await
                .map_err(|e| mgmt_err(e, "subscribe_routes"))
        })
    }

    fn refresh_routes(&self, req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .refresh_routes(req)
                .await
                .map_err(|e| mgmt_err(e, "refresh_routes"))
        })
    }

    fn list_jobs(&self, req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .jobs(req)
                .await
                .map_err(|e| mgmt_err(e, "list_jobs"))
        })
    }

    fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .job_in_workspace(&req.command_id, req.workspace_id.as_deref())
                .await
                .map_err(|e| mgmt_err(e, "get_job"))
        })
    }

    fn pause_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .pause_in_workspace(&req.command_id, req.workspace_id.as_deref())
                .await
                .map_err(|e| mgmt_err(e, "pause_job"))
        })
    }

    fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .cancel_in_workspace(&req.command_id, req.workspace_id.as_deref())
                .await
                .map_err(|f| f.connect_error())
        })
    }

    fn list_job_targets(
        &self,
        req: ListJobTargetsRequest,
    ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .job_targets(req)
                .await
                .map_err(|e| mgmt_err(e, "list_job_targets"))
        })
    }

    fn list_job_results(
        &self,
        req: MappingPage,
    ) -> BoxFuture<'_, Result<JobResults, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .job_results(req)
                .await
                .map_err(|e| mgmt_err(e, "list_job_results"))
        })
    }

    fn watch_job_progress(
        &self,
        req: JobKey,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>
    {
        Box::pin(async move {
            let stream = match req.workspace_id.as_deref().filter(|w| !w.is_empty()) {
                Some(ws) => {
                    let space = weft_core::items::ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: ws.to_owned(),
                    };
                    self.as_ref()
                        .watch_workspace_progress(&req.command_id, &space)
                        .await
                        .map_err(|e| mgmt_err(e, "watch_job_progress"))?
                }
                None => self
                    .as_ref()
                    .watch_progress(&req.command_id)
                    .await
                    .map_err(|e| mgmt_err(e, "watch_job_progress"))?,
            };
            let boxed: BoxStream<'static, Result<JobProgress, ConnectError>> = Box::pin(
                futures::stream::unfold(stream, |mut s| async move {
                    let frame = s.message().await?;
                    Some((Ok(frame), s))
                }),
            );
            Ok(boxed)
        })
    }
}

impl ManagementBackend for ManagementServiceClient<Transport> {
    fn list_provider_groups(
        &self,
        req: ListSubscriptionProviderGroupsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_subscription_provider_groups(self, req)
                .await?
                .into_owned())
        })
    }

    fn list_subscriptions(
        &self,
        req: ListSubscriptionsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_subscriptions(self, req)
                .await?
                .into_owned())
        })
    }

    fn ensure_subscription(
        &self,
        req: EnsureSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::ensure_subscription(self, req)
                .await?
                .into_owned())
        })
    }

    fn update_subscription(
        &self,
        req: UpdateSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::update_subscription(self, req)
                .await?
                .into_owned())
        })
    }

    fn set_subscription_enabled(
        &self,
        req: SetSubscriptionEnabledRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::set_subscription_enabled(self, req)
                .await?
                .into_owned())
        })
    }

    fn run_subscription_now(
        &self,
        req: RunSubscriptionNowRequest,
    ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::run_subscription_now(self, req)
                .await?
                .into_owned())
        })
    }

    fn preview_paid_subscriptions(
        &self,
        req: PaidSubscriptionPreviewRequest,
    ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::preview_paid_subscriptions(self, req)
                .await?
                .into_owned())
        })
    }

    fn apply_paid_subscription_sync(
        &self,
        req: ApplyPaidSubscriptionSyncRequest,
    ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::apply_paid_subscription_sync(self, req)
                .await?
                .into_owned())
        })
    }

    fn list_subscription_runs(
        &self,
        req: SubscriptionHistoryRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_subscription_runs(self, req)
                .await?
                .into_owned())
        })
    }

    fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_routes(self, api::Empty::default())
                .await?
                .into_owned())
        })
    }

    fn enable_route(&self, req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::enable_route(self, req).await?;
            Ok(())
        })
    }

    fn put_route_pool(&self, req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::put_route_pool(self, req).await?;
            Ok(())
        })
    }

    fn import_routes(&self, req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::import_routes(self, req).await?;
            Ok(())
        })
    }

    fn subscribe_routes(&self, req: RouteSubscribe) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::subscribe_routes(self, req).await?;
            Ok(())
        })
    }

    fn refresh_routes(&self, req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::refresh_routes(self, req).await?;
            Ok(())
        })
    }

    fn list_jobs(&self, req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_jobs(self, req)
                .await?
                .into_owned())
        })
    }

    fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::get_job(self, req)
                .await?
                .into_owned())
        })
    }

    fn pause_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::pause_job(self, req)
                .await?
                .into_owned())
        })
    }

    fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::cancel_job(self, req)
                .await?
                .into_owned())
        })
    }

    fn list_job_targets(
        &self,
        req: ListJobTargetsRequest,
    ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_job_targets(self, req)
                .await?
                .into_owned())
        })
    }

    fn list_job_results(
        &self,
        req: MappingPage,
    ) -> BoxFuture<'_, Result<JobResults, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_job_results(self, req)
                .await?
                .into_owned())
        })
    }

    fn watch_job_progress(
        &self,
        req: JobKey,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>
    {
        Box::pin(async move {
            let stream = ManagementServiceClient::watch_job_progress(self, req).await?;
            let boxed: BoxStream<'static, Result<JobProgress, ConnectError>> = Box::pin(
                futures::stream::unfold(stream, |mut s| async move {
                    match s.message().await {
                        Ok(Some(view)) => Some((Ok(view.to_owned_message()), s)),
                        Ok(None) => None,
                        Err(err) => Some((Err(err), s)),
                    }
                }),
            );
            Ok(boxed)
        })
    }
}

// --- Wire conversion helpers ---

fn route_choice_to_wire(choice: &RouteChoiceValue) -> Option<RouteChoice> {
    let selection = match choice {
        RouteChoiceValue::Inherit => return None,
        RouteChoiceValue::Local => route_choice::Selection::Local(true),
        RouteChoiceValue::Direct => route_choice::Selection::Direct(true),
        RouteChoiceValue::Node { node_id } => route_choice::Selection::Node(node_id.clone()),
        RouteChoiceValue::Pool { pool_id } => route_choice::Selection::Pool(pool_id.clone()),
    };
    Some(RouteChoice {
        selection: Some(selection),
        ..Default::default()
    })
}

fn route_choice_from_wire(choice: &RouteChoice) -> RouteChoiceValue {
    match choice.selection.as_ref() {
        Some(route_choice::Selection::Local(true)) => RouteChoiceValue::Local,
        Some(route_choice::Selection::Direct(true)) => RouteChoiceValue::Direct,
        Some(route_choice::Selection::Node(id)) => RouteChoiceValue::Node {
            node_id: id.clone(),
        },
        Some(route_choice::Selection::Pool(id)) => RouteChoiceValue::Pool {
            pool_id: id.clone(),
        },
        _ => RouteChoiceValue::Inherit,
    }
}

fn wire_provider_group_to_state(group: SubscriptionProviderGroup) -> ProviderGroupState {
    let caps = group.capabilities.as_option();
    let accounts = caps
        .map(|c| {
            c.accounts
                .iter()
                .map(|a| ProviderAccountOption {
                    account_id: a.account_id.clone(),
                    provider: a.provider.clone(),
                    label: a.label.clone(),
                    enabled: a.enabled,
                    credential_ready: a.credential_ready,
                })
                .collect()
        })
        .unwrap_or_default();
    let manifest_metadata = caps
        .filter(|c| !c.manifest_metadata.is_empty())
        .and_then(|c| ProviderManifestMetadata::parse(&c.manifest_metadata).ok());

    ProviderGroupState {
        provider_id: group.provider,
        label: group.label,
        plugin_available: group.plugin_available,
        authorized: group.authorized,
        unavailable_reason: group.unavailable_reason,
        total_subscription_count: group.subscription_count,
        supports_paid_sync: group.supports_paid_sync,
        provider_route_override: group
            .provider_route_override
            .as_option()
            .map(route_choice_from_wire),
        route_ready: group.route_ready,
        route_unavailable_reason: group.route_unavailable_reason,
        accounts,
        manifest_metadata,
        entries: Vec::new(),
        next_cursor: None,
        has_more: group.subscription_count > 0,
        loading_page: false,
    }
}

fn wire_last_run(run: &SubscriptionLastRun) -> SettledRunSummary {
    SettledRunSummary {
        command_id: run.command_id.clone(),
        started_at_ms: run.started_at_ms,
        finished_at_ms: run.finished_at_ms,
        state: run.state.clone(),
        published: run.published,
        failed: run.failed,
        skipped: run.skipped,
        projection_quarantined: run.projection_quarantined,
        diagnostic_label: run.diagnostic_label.clone(),
    }
}

fn wire_subscription_entry_to_row(entry: SubscriptionEntry) -> Result<SubscriptionRowState, UiError> {
    let subscription_id = entry
        .key
        .as_option()
        .map(|k| k.item_id.clone())
        .unwrap_or_default();
    let draft: SubscriptionDraft = serde_json::from_slice(&entry.draft_json)
        .map_err(|e| UiError::invalid_argument(format!("invalid subscription draft JSON: {e}")))?;

    let effective_route = match entry.effective_route.as_option() {
        Some(er) => EffectiveRouteDisplay {
            source: match er.source.as_known() {
                Some(api::EffectiveRouteSource::ProviderOverride) => {
                    EffectiveRouteSource::ProviderOverride
                }
                Some(api::EffectiveRouteSource::SubscriptionConfig) => {
                    EffectiveRouteSource::SubscriptionConfig
                }
                _ => EffectiveRouteSource::Unconfigured,
            },
            choice: er.choice.as_option().map(route_choice_from_wire),
            ready: er.ready,
            unavailable_reason: er.unavailable_reason.clone(),
        },
        None => EffectiveRouteDisplay {
            source: EffectiveRouteSource::Unconfigured,
            choice: None,
            ready: false,
            unavailable_reason: Some("route_unconfigured".into()),
        },
    };

    let (next_check_at_ms, blocked_reason, runtime_active) = match entry.runtime.as_option() {
        Some(rt) => (
            rt.next_check_at_ms,
            rt.paused_reason.clone(),
            rt.active_command_id.clone(),
        ),
        None => (None, None, None),
    };

    // Populate `last_settled_run` EXCLUSIVELY from `entry.last_settled_run` —
    // NEVER fall back to `entry.last_run` which may describe an active first run (P1-22)!
    let last_settled_run = entry.last_settled_run.as_option().map(wire_last_run);

    Ok(SubscriptionRowState {
        subscription_id,
        revision: entry.revision,
        draft,
        next_check_at_ms,
        blocked_reason,
        effective_route,
        active_run_command_id: entry.active_run_command_id.or(runtime_active),
        active_route_choice: entry
            .active_route_choice
            .as_option()
            .map(route_choice_from_wire),
        live_progress: None,
        run_now: None,
        last_settled_run,
        settled_quarantine_count: entry.settled_quarantine_count.unwrap_or(0),
        run_history: Vec::new(),
    })
}

fn wire_run_now_receipt_to_state(receipt: RunSubscriptionNowReceipt) -> RunNowState {
    match receipt.status.as_str() {
        "accepted" => RunNowState::Accepted {
            request_id: receipt.command_id,
            run_command_id: receipt.run_command_id,
        },
        "reused" => RunNowState::Reused {
            request_id: receipt.command_id,
            run_command_id: receipt.run_command_id,
        },
        "deferred" => RunNowState::Deferred {
            request_id: receipt.command_id,
            reason: receipt
                .deferred_reason
                .unwrap_or(receipt.reason),
            blocking_run_id: receipt.blocking_run_command_id,
            earliest_at_ms: receipt.earliest_at_ms.or(receipt.deferred_until_ms),
            pending_wakeup: receipt.pending,
        },
        "cancelled" => RunNowState::Cancelled {
            request_id: receipt.command_id,
        },
        _ => RunNowState::Rejected {
            request_id: receipt.command_id,
            reason: receipt.reason,
        },
    }
}

fn wire_paid_preview_to_state(preview: PaidSubscriptionPreview) -> PaidSyncPreviewState {
    let items = preview
        .items
        .into_iter()
        .map(|it| PaidSyncPreviewItemState {
            target_key: it.target_key,
            display_name: it.display_name,
            status: match it.status.as_known() {
                Some(api::PaidSyncItemStatus::Added) => PaidSyncItemStatus::Added,
                Some(api::PaidSyncItemStatus::Existing) => PaidSyncItemStatus::Existing,
                Some(api::PaidSyncItemStatus::Conflict) => PaidSyncItemStatus::Conflict,
                _ => PaidSyncItemStatus::MayPause,
            },
            existing_subscription_id: it.existing_subscription_id,
            conflict_reason: it.conflict_reason,
            expires_at_ms: it.expires_at_ms,
            paid: it.paid,
            plan_label: it.plan_label,
        })
        .collect();
    PaidSyncPreviewState {
        preview_id: preview.preview_id,
        node_id: preview.node_id,
        workspace_id: preview.workspace_id,
        provider: preview.provider,
        account_id: preview.account_id,
        batch_id: preview.batch_id,
        rule_version: preview.rule_version,
        created_at_ms: u64::try_from(preview.created_at_ms).unwrap_or(0),
        expires_at_ms: u64::try_from(preview.expires_at_ms).unwrap_or(0),
        complete: preview.complete,
        incomplete_reason: preview.incomplete_reason,
        items,
        added_count: preview.added_count,
        existing_count: preview.existing_count,
        conflict_count: preview.conflict_count,
        may_pause_count: preview.may_pause_count,
        last_receipt: None,
    }
}

fn wire_paid_receipt_to_state(receipt: ApplyPaidSubscriptionSyncReceipt) -> PaidSyncApplyReceiptState {
    let items = receipt
        .items
        .into_iter()
        .map(|it| PaidSyncReconcileItemState {
            target_key: it.target_key,
            outcome: match it.outcome.as_known() {
                Some(api::PaidSyncReconcileOutcome::Created) => PaidSyncReconcileOutcome::Created,
                Some(api::PaidSyncReconcileOutcome::Reused) => PaidSyncReconcileOutcome::Reused,
                Some(api::PaidSyncReconcileOutcome::Paused) => PaidSyncReconcileOutcome::Paused,
                Some(api::PaidSyncReconcileOutcome::Conflict) => PaidSyncReconcileOutcome::Conflict,
                Some(api::PaidSyncReconcileOutcome::SkippedIncomplete) => {
                    PaidSyncReconcileOutcome::SkippedIncomplete
                }
                _ => PaidSyncReconcileOutcome::SkippedPolicy,
            },
            subscription_id: it.subscription_id,
            reason: it.reason,
        })
        .collect();
    PaidSyncApplyReceiptState {
        command_id: receipt.command_id,
        preview_id: receipt.preview_id,
        complete: receipt.complete,
        pause_missing: receipt.pause_missing,
        duplicate: receipt.duplicate,
        created_count: receipt.created_count,
        reused_count: receipt.reused_count,
        paused_count: receipt.paused_count,
        conflict_count: receipt.conflict_count,
        items,
    }
}

fn wire_route_list_to_catalog(list: RouteList) -> RouteCatalogSnapshot {
    RouteCatalogSnapshot {
        generation: list.generation,
        direct_enabled: list.direct_enabled,
        active_leases: list.active,
        queued_leases: list.queued,
        closed: list.closed,
        candidate_pending: list.candidate_pending,
        failure: list.failure,
        subscriptions: list
            .subscriptions
            .into_iter()
            .map(|s| RouteSubscriptionDisplay {
                masked_label: mask_route_subscription_label(&s.id),
                subscription_id: s.id,
                node_count: s.node_count,
                refresh_pending: list.candidate_pending,
                last_refreshed_at_ms: None,
                last_error: None,
            })
            .collect(),
        nodes: list
            .nodes
            .into_iter()
            .map(|n| RouteNodeDisplay {
                id: n.id,
                name: n.name,
                enabled: n.enabled,
                subscription_id: n.subscription_id,
            })
            .collect(),
        pools: list
            .pools
            .into_iter()
            .map(|p| RoutePoolDisplay {
                id: p.id,
                node_ids: p.node_ids,
                selected_node: p.selected_node,
            })
            .collect(),
    }
}

fn map_total_kind(kind: Option<TaskTotalKind>) -> TotalKind {
    match kind {
        Some(TaskTotalKind::Exact) => TotalKind::Exact,
        Some(TaskTotalKind::Estimated) => TotalKind::Estimated,
        _ => TotalKind::Unknown,
    }
}

fn map_waiting_reason(reason: Option<ProgressWaitingReason>) -> WaitingReason {
    match reason {
        Some(ProgressWaitingReason::Queued) => WaitingReason::Queued,
        Some(ProgressWaitingReason::Paused) => WaitingReason::Paused,
        Some(ProgressWaitingReason::Backoff) => WaitingReason::Backoff,
        Some(ProgressWaitingReason::Stalled) => WaitingReason::Stalled,
        Some(ProgressWaitingReason::Reused) => WaitingReason::Reused,
        Some(ProgressWaitingReason::Disconnected) => WaitingReason::Disconnected,
        Some(ProgressWaitingReason::Estimating) => WaitingReason::Estimating,
        _ => WaitingReason::None,
    }
}

fn map_phase_name(phase: Option<TaskPhase>) -> String {
    match phase {
        Some(p) => {
            let s = format!("{p:?}").to_lowercase();
            s.strip_prefix("task_phase_").unwrap_or(&s).to_owned()
        }
        None => "unspecified".into(),
    }
}

fn map_unit_name(unit: Option<TaskUnit>) -> String {
    match unit {
        Some(u) => {
            let s = format!("{u:?}").to_lowercase();
            s.strip_prefix("task_unit_").unwrap_or(&s).to_owned()
        }
        None => "none".into(),
    }
}

fn wire_stage_meter(stage: StageMetering) -> StageMeterView {
    StageMeterView {
        phase: map_phase_name(stage.phase.as_known()),
        unit: map_unit_name(stage.unit.as_known()),
        stage_instance: stage.stage_instance,
        completed: stage.completed,
        total: stage.total,
        total_kind: map_total_kind(stage.total_kind.as_known()),
        percent: stage.percent,
        rate_per_sec: stage.rate_per_sec,
        eta_seconds: stage.eta_seconds,
        eta_basis: stage.eta_basis,
        waiting_reason: map_waiting_reason(stage.waiting_reason.as_known()),
        bytes_retried: stage.bytes_retried,
    }
}

fn wire_job_to_row(node_id: &str, job: Job) -> JobRowState {
    let state = match job.state.as_str() {
        "pending" | "queued" => ObservedJobState::Pending,
        "running" => ObservedJobState::Running,
        "paused" => ObservedJobState::Paused,
        "completed" => ObservedJobState::Succeeded,
        "cancelled" => ObservedJobState::Cancelled,
        "failed" => ObservedJobState::Failed,
        _ => ObservedJobState::Unobserved,
    };
    let mut progress = JobProgressView {
        // Keep durable `job.revision` strictly SEPARATE from live observation `generation` (P1-12)!
        // Initializing `generation = 0` ensures live stream frames (generation >= 1) are accepted.
        watermark: ObservationWatermark {
            attempt: u32::try_from(job.attempt.unwrap_or(0)).unwrap_or(0),
            generation: 0,
            sequence: 0,
            stage_instance: 0,
            observation_id: String::new(),
        },
        observation_status: if state.is_terminal() {
            ObservationLifecycleStatus::Completed
        } else if matches!(state, ObservedJobState::Running | ObservedJobState::Draining) {
            ObservationLifecycleStatus::Live
        } else {
            ObservationLifecycleStatus::InactiveUnobserved
        },
        state,
        phase: job.state.clone(),
        completed: job.bytes_done_total,
        total: (job.known_bytes > 0).then_some(job.known_bytes),
        total_kind: if job.files_without_size == 0 && job.directories_pending == 0 && job.known_bytes > 0 {
            TotalKind::Exact
        } else if job.known_bytes > 0 {
            TotalKind::Estimated
        } else {
            TotalKind::Unknown
        },
        exact_percent: (job.known_bytes > 0)
            .then(|| (job.bytes_done_total as f64 / job.known_bytes as f64) * 100.0),
        display_percent: None,
        bytes_retried: job.bytes_retried,
        rate_per_sec: None,
        eta_seconds: None,
        eta_basis: String::new(),
        waiting_reason: if state == ObservedJobState::Paused {
            WaitingReason::Paused
        } else {
            WaitingReason::None
        },
        observation_stale: false,
        targets_known: job.targets,
        targets_done: job.published_files,
        targets_final: job.directories_pending == 0,
        last_sample_at_ms: 0,
        stage_meters: Vec::new(),
    };
    progress.clamp_display_percent();

    JobRowState {
        name: if job.provider_id.is_empty() {
            job.command_id.clone()
        } else {
            format!("{} ({})", job.provider_id, job.command_id)
        },
        run_command_id: job.command_id,
        namespace: "trove".into(),
        workspace_id: job.workspace_id,
        node_id: node_id.to_owned(),
        provider_id: job.provider_id,
        durable_revision: job.revision,
        progress,
        expanded: false,
        targets: BTreeMap::new(),
        next_target_cursor: None,
        has_more_targets: true,
        supports_pause: state == ObservedJobState::Running,
        supports_resume: state == ObservedJobState::Paused,
        supports_cancel: !state.is_terminal(),
        supports_retry: state == ObservedJobState::Failed,
        error_id: job.error_id,
    }
}

fn map_observation_status(frame: &JobProgress) -> ObservationLifecycleStatus {
    match frame.observation_status.as_known() {
        Some(ProgressObservationStatus::Live) => ObservationLifecycleStatus::Live,
        Some(ProgressObservationStatus::Completed) => ObservationLifecycleStatus::Completed,
        Some(ProgressObservationStatus::InactiveUnobserved) => {
            ObservationLifecycleStatus::InactiveUnobserved
        }
        _ => match frame.state.as_known() {
            Some(TaskState::Running | TaskState::Draining) => ObservationLifecycleStatus::Live,
            Some(
                TaskState::Succeeded | TaskState::Cancelled | TaskState::Failed | TaskState::Paused,
            ) => ObservationLifecycleStatus::Completed,
            _ => ObservationLifecycleStatus::InactiveUnobserved,
        },
    }
}

fn wire_job_progress_to_view(
    frame: JobProgress,
) -> (
    ObservationLifecycleStatus,
    JobProgressView,
    Vec<JobTargetRowState>,
) {
    let observation_status = map_observation_status(&frame);
    let state = match frame.state.as_known() {
        Some(TaskState::Running) => ObservedJobState::Running,
        Some(TaskState::Draining) => ObservedJobState::Draining,
        Some(TaskState::Paused) => ObservedJobState::Paused,
        Some(TaskState::Succeeded) => ObservedJobState::Succeeded,
        Some(TaskState::Cancelled) => ObservedJobState::Cancelled,
        Some(TaskState::Failed) => ObservedJobState::Failed,
        _ => match frame.durable_state.and_then(|d| d.as_known()) {
            Some(DurableJobState::Pending) => ObservedJobState::Pending,
            Some(DurableJobState::Paused) => ObservedJobState::Paused,
            Some(DurableJobState::Completed) => ObservedJobState::Succeeded,
            Some(DurableJobState::Cancelled) => ObservedJobState::Cancelled,
            Some(DurableJobState::Failed) => ObservedJobState::Failed,
            _ => ObservedJobState::Unobserved,
        },
    };
    let mut progress = JobProgressView {
        watermark: ObservationWatermark {
            attempt: u32::try_from(frame.attempt.unwrap_or(1)).unwrap_or(1),
            generation: frame.generation,
            sequence: frame.sequence,
            stage_instance: frame.stage_instance,
            observation_id: frame.observation_id.unwrap_or_default(),
        },
        observation_status,
        state,
        phase: map_phase_name(frame.phase.as_known()),
        completed: frame.bytes_done_total,
        total: frame.bytes_total,
        total_kind: map_total_kind(frame.total_kind.as_known()),
        exact_percent: frame.exact_percent,
        display_percent: frame.percent,
        bytes_retried: frame.bytes_retried,
        rate_per_sec: frame.rate_per_sec,
        eta_seconds: frame.eta_seconds,
        eta_basis: frame.eta_basis,
        waiting_reason: map_waiting_reason(frame.waiting_reason.as_known()),
        observation_stale: frame.observation_stale,
        targets_known: frame.targets_known,
        targets_done: frame.targets_done,
        targets_final: frame.targets_final,
        last_sample_at_ms: frame
            .sampled_at_ms
            .and_then(|v| u64::try_from(v).ok())
            .unwrap_or(0),
        stage_meters: frame.stage_meters.into_iter().map(wire_stage_meter).collect(),
    };
    progress.clamp_display_percent();

    let targets = frame
        .active_targets
        .into_iter()
        .map(|t| {
            let stage = t.stage.as_option();
            JobTargetRowState {
                name: t.target_key.clone(),
                target_key: t.target_key,
                media_kind: "file".into(),
                directory: false,
                watermark: ObservationWatermark {
                    attempt: t.attempt,
                    generation: t.generation,
                    sequence: t.sequence,
                    stage_instance: t.stage_instance,
                    observation_id: t.observation_id,
                },
                phase: map_phase_name(stage.and_then(|s| s.phase.as_known())),
                unit: map_unit_name(stage.and_then(|s| s.unit.as_known())),
                completed: stage.map_or(t.received_bytes, |s| s.completed),
                total: stage.and_then(|s| s.total).or(t.received_total),
                total_kind: map_total_kind(t.total_kind.as_known()),
                percent: stage.and_then(|s| s.percent),
                rate_per_sec: t.rate_per_sec,
                eta_seconds: t.eta_seconds,
                eta_basis: t.eta_basis,
                waiting_reason: map_waiting_reason(t.waiting_reason.as_known()),
                bytes_retried: t.bytes_retried,
                sealed: false,
                projected: false,
                excluded: false,
                observation_stale: t.observation_stale,
                failure_label: None,
                stage_meters: t.stage_meters.into_iter().map(wire_stage_meter).collect(),
            }
        })
        .collect();

    (observation_status, progress, targets)
}

fn wire_job_target_to_row(t: JobTarget) -> JobTargetRowState {
    JobTargetRowState {
        target_key: t.target_key,
        name: t.name,
        media_kind: if t.directory { "directory" } else { "file" }.into(),
        directory: t.directory,
        watermark: ObservationWatermark {
            attempt: t.attempt,
            generation: t.generation,
            sequence: t.sequence,
            stage_instance: t.stage_instance,
            observation_id: t.observation_id,
        },
        phase: map_phase_name(t.phase.as_known()),
        unit: map_unit_name(t.unit.as_known()),
        completed: t.completed,
        total: t.total,
        total_kind: map_total_kind(t.total_kind.as_known()),
        percent: t.percent,
        rate_per_sec: t.rate_per_sec,
        eta_seconds: t.eta_seconds,
        eta_basis: t.eta_basis,
        waiting_reason: map_waiting_reason(t.waiting_reason.as_known()),
        bytes_retried: t.bytes_retried,
        sealed: t.sealed,
        projected: t.projected,
        excluded: t.excluded,
        observation_stale: t.observation_stale,
        failure_label: t
            .failure
            .as_option()
            .and_then(|f| f.diagnostic_label.clone()),
        stage_meters: t.stage_meters.into_iter().map(wire_stage_meter).collect(),
    }
}

fn wire_job_results_summary(summary: &JobResultsSummary) -> BatchResultsSummary {
    BatchResultsSummary {
        processed_count: summary.processed_count,
        added_projected_files: summary.added_projected_files,
        updated_projected_files: summary.updated_projected_files,
        imported_file_count: summary.imported_file_count,
        imported_work_count: summary.imported_work_count,
        unchanged_count: summary.unchanged_count,
        confirmed_skip_count: summary.confirmed_skip_count,
        skipped_count: summary.skipped_count,
        failed_count: summary.failed_count,
        quarantined_count: summary.quarantined_count,
        directory_count: summary.directory_count,
        missing_mapping_count: summary.missing_mapping_count,
        total_targets: summary.total_targets,
        results_expired: summary.results_expired,
        imported_file_ids: summary.imported_file_ids.clone(),
        imported_work_ids: summary.imported_work_ids.clone(),
    }
}

fn wire_job_results_to_entries(
    results: JobResults,
) -> (
    ResultsCoverage,
    Vec<BatchResultEntry>,
    Option<BatchResultsSummary>,
    Option<String>,
) {
    let coverage = match results.coverage.as_str() {
        "complete" => ResultsCoverage::Complete,
        "partial" => ResultsCoverage::Partial,
        "expired" => ResultsCoverage::Expired,
        "evicted" => ResultsCoverage::Evicted,
        "unavailable" => ResultsCoverage::Unavailable,
        _ => ResultsCoverage::Live,
    };
    let summary = results
        .summary
        .as_option()
        .map(wire_job_results_summary);
    let entries = results
        .results
        .into_iter()
        .map(|r: JobResult| {
            let outcome = match r.outcome_kind.as_known() {
                Some(api::JobResultOutcome::Added) => BatchResultOutcome::Added,
                Some(api::JobResultOutcome::Updated) => BatchResultOutcome::Updated,
                Some(api::JobResultOutcome::Unchanged) => BatchResultOutcome::Unchanged,
                Some(api::JobResultOutcome::Skipped) => BatchResultOutcome::Skipped,
                Some(api::JobResultOutcome::Failed) => BatchResultOutcome::Failed,
                Some(api::JobResultOutcome::Directory) => BatchResultOutcome::Directory,
                Some(api::JobResultOutcome::Quarantined) => BatchResultOutcome::Quarantined,
                _ => match r.outcome.as_str() {
                    "added" | "created" | "published" => BatchResultOutcome::Added,
                    "updated" => BatchResultOutcome::Updated,
                    "unchanged" => BatchResultOutcome::Unchanged,
                    "failed" => BatchResultOutcome::Failed,
                    "quarantined" => BatchResultOutcome::Quarantined,
                    _ => BatchResultOutcome::Skipped,
                },
            };
            // Transport ALL authorized Work IDs from `JobResult.work_ids` (P1-23)!
            let mut work_ids_set = BTreeSet::new();
            for wid in r.work_ids {
                if !wid.is_empty() {
                    work_ids_set.insert(wid);
                }
            }
            if let Some(wid) = &r.work_id
                && !wid.is_empty()
            {
                work_ids_set.insert(wid.clone());
            }
            let work_ids: Vec<String> = work_ids_set.into_iter().collect();
            let primary_work_id = r.work_id.or_else(|| work_ids.first().cloned());
            BatchResultEntry {
                target_key: r.target_key,
                outcome,
                projected: r.projected,
                quarantined: r.quarantined,
                directory: r.directory,
                file_id: r.file_id.or(r.item_id),
                work_id: primary_work_id,
                work_ids,
            }
        })
        .collect();
    let next = (!results.next.is_empty()).then_some(results.next);
    (coverage, entries, summary, next)
}

// --- Standalone executors ---

pub async fn execute_subscription_work<B: ManagementBackend>(
    backend: &B,
    work: SubscriptionOpsWork,
) -> SubscriptionOpsReply {
    match work {
        SubscriptionOpsWork::ListProviderGroups { workspace_id, .. } => {
            match backend
                .list_provider_groups(ListSubscriptionProviderGroupsRequest {
                    workspace_id,
                    ..Default::default()
                })
                .await
            {
                Ok(resp) => SubscriptionOpsReply::ProviderGroupsLoaded {
                    groups: resp
                        .groups
                        .into_iter()
                        .map(wire_provider_group_to_state)
                        .collect(),
                },
                Err(err) => SubscriptionOpsReply::Failed {
                    provider_id: None,
                    error: UiError::from(err),
                },
            }
        }
        SubscriptionOpsWork::ListGroupSubscriptions {
            workspace_id,
            provider_id,
            after,
            limit,
            ..
        } => {
            let append = !after.is_empty();
            match backend
                .list_subscriptions(ListSubscriptionsRequest {
                    workspace_id,
                    after,
                    limit,
                    include_summary: true,
                    provider: Some(provider_id.clone()),
                    ..Default::default()
                })
                .await
            {
                Ok(resp) => {
                    let mut rows = Vec::with_capacity(resp.entries.len());
                    for entry in resp.entries {
                        match wire_subscription_entry_to_row(entry) {
                            Ok(row) => rows.push(row),
                            Err(err) => {
                                return SubscriptionOpsReply::Failed {
                                    provider_id: Some(provider_id),
                                    error: err,
                                };
                            }
                        }
                    }
                    SubscriptionOpsReply::GroupPageLoaded {
                        provider_id,
                        entries: rows,
                        next_cursor: (!resp.next.is_empty()).then_some(resp.next),
                        append,
                    }
                }
                Err(err) => SubscriptionOpsReply::Failed {
                    provider_id: Some(provider_id),
                    error: UiError::from(err),
                },
            }
        }
        SubscriptionOpsWork::EnsureSubscription {
            command_id,
            workspace_id,
            draft,
        } => {
            let draft_json = match serde_json::to_vec(&draft) {
                Ok(b) => b,
                Err(e) => {
                    return SubscriptionOpsReply::Failed {
                        provider_id: Some(draft.source_provider),
                        error: UiError::invalid_argument(e.to_string()),
                    };
                }
            };
            match backend
                .ensure_subscription(EnsureSubscriptionRequest {
                    command_id,
                    workspace_id,
                    draft_json,
                    ..Default::default()
                })
                .await
            {
                Ok(entry) => match wire_subscription_entry_to_row(entry) {
                    Ok(row) => SubscriptionOpsReply::SubscriptionUpserted {
                        entry: Box::new(row),
                    },
                    Err(error) => SubscriptionOpsReply::Failed {
                        provider_id: Some(draft.source_provider),
                        error,
                    },
                },
                Err(err) => SubscriptionOpsReply::Failed {
                    provider_id: Some(draft.source_provider),
                    error: UiError::from_write_error(err),
                },
            }
        }
        SubscriptionOpsWork::UpdateSubscription {
            command_id,
            workspace_id,
            subscription_id,
            expected_revision,
            config,
        } => {
            let config_json = match serde_json::to_vec(&config) {
                Ok(b) => b,
                Err(e) => {
                    return SubscriptionOpsReply::Failed {
                        provider_id: None,
                        error: UiError::invalid_argument(e.to_string()),
                    };
                }
            };
            match backend
                .update_subscription(UpdateSubscriptionRequest {
                    command_id,
                    key: Some(SubscriptionKey {
                        workspace_id,
                        item_id: subscription_id,
                        ..Default::default()
                    })
                    .into(),
                    config_json,
                    expected_revision,
                    ..Default::default()
                })
                .await
            {
                Ok(entry) => match wire_subscription_entry_to_row(entry) {
                    Ok(row) => SubscriptionOpsReply::SubscriptionUpserted {
                        entry: Box::new(row),
                    },
                    Err(error) => SubscriptionOpsReply::Failed {
                        provider_id: None,
                        error,
                    },
                },
                Err(err) => SubscriptionOpsReply::Failed {
                    provider_id: None,
                    error: UiError::from_write_error(err),
                },
            }
        }
        SubscriptionOpsWork::SetSubscriptionEnabled {
            command_id,
            workspace_id,
            subscription_id,
            enabled,
            clear_credential_pause,
        } => {
            match backend
                .set_subscription_enabled(SetSubscriptionEnabledRequest {
                    command_id,
                    key: Some(SubscriptionKey {
                        workspace_id,
                        item_id: subscription_id,
                        ..Default::default()
                    })
                    .into(),
                    enabled,
                    clear_credential_pause,
                    ..Default::default()
                })
                .await
            {
                Ok(entry) => match wire_subscription_entry_to_row(entry) {
                    Ok(row) => SubscriptionOpsReply::SubscriptionUpserted {
                        entry: Box::new(row),
                    },
                    Err(error) => SubscriptionOpsReply::Failed {
                        provider_id: None,
                        error,
                    },
                },
                Err(err) => SubscriptionOpsReply::Failed {
                    provider_id: None,
                    error: UiError::from_write_error(err),
                },
            }
        }
        SubscriptionOpsWork::RunSubscriptionNow {
            request_id,
            workspace_id,
            subscription_id,
            expected_revision,
            defer,
            query,
            cancel,
        } => {
            match backend
                .run_subscription_now(RunSubscriptionNowRequest {
                    command_id: request_id.clone(),
                    key: Some(SubscriptionKey {
                        workspace_id,
                        item_id: subscription_id.clone(),
                        ..Default::default()
                    })
                    .into(),
                    expected_revision,
                    defer,
                    query,
                    cancel,
                    ..Default::default()
                })
                .await
            {
                Ok(receipt) => SubscriptionOpsReply::RunNowReceipt {
                    subscription_id,
                    state: wire_run_now_receipt_to_state(receipt),
                },
                Err(err) => {
                    let ui_err = UiError::from_write_error(err);
                    if ui_err.code == crate::error::UiErrorCode::OutcomeUnknown {
                        SubscriptionOpsReply::RunNowUnknown {
                            subscription_id,
                            request_id,
                        }
                    } else {
                        SubscriptionOpsReply::RunNowFailed {
                            subscription_id,
                            request_id,
                            error: ui_err,
                        }
                    }
                }
            }
        }
        SubscriptionOpsWork::PreviewPaidSync {
            workspace_id,
            provider_id,
            account_id,
            route,
        } => {
            match backend
                .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
                    workspace_id,
                    provider: provider_id.clone(),
                    account_id,
                    route: route_choice_to_wire(&route).into(),
                    ..Default::default()
                })
                .await
            {
                Ok(preview) => SubscriptionOpsReply::PaidSyncPreviewLoaded {
                    preview: Box::new(wire_paid_preview_to_state(preview)),
                },
                Err(err) => SubscriptionOpsReply::Failed {
                    provider_id: Some(provider_id),
                    error: UiError::from(err),
                },
            }
        }
        SubscriptionOpsWork::ApplyPaidSync {
            command_id,
            preview_id,
            node_id,
            workspace_id,
            provider,
            account_id,
            batch_id,
            rule_version,
            pause_missing,
            expect_complete,
        } => {
            match backend
                .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
                    command_id: command_id.clone(),
                    preview_id,
                    node_id,
                    workspace_id,
                    provider: provider.clone(),
                    account_id,
                    batch_id,
                    rule_version,
                    pause_missing,
                    expect_complete,
                    ..Default::default()
                })
                .await
            {
                Ok(receipt) => SubscriptionOpsReply::PaidSyncApplied {
                    receipt: Box::new(wire_paid_receipt_to_state(receipt)),
                },
                Err(err) => SubscriptionOpsReply::PaidSyncApplyFailed {
                    command_id,
                    provider_id: provider,
                    error: UiError::from_write_error(err),
                },
            }
        }
        SubscriptionOpsWork::ListSubscriptionRuns {
            workspace_id,
            subscription_id,
        } => {
            match backend
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(SubscriptionKey {
                        workspace_id,
                        item_id: subscription_id.clone(),
                        ..Default::default()
                    })
                    .into(),
                    after: String::new(),
                    limit: 32,
                    newest_first: true,
                    ..Default::default()
                })
                .await
            {
                Ok(hist) => {
                    let runs = hist
                        .runs
                        .into_iter()
                        .map(|r| SettledRunSummary {
                            command_id: r.command_id,
                            started_at_ms: r.started_at_ms,
                            finished_at_ms: r.finished_at_ms,
                            state: r.state,
                            published: r.published,
                            failed: r.failed,
                            skipped: r.skipped,
                            projection_quarantined: 0,
                            diagnostic_label: r.diagnostic_label,
                        })
                        .collect();
                    SubscriptionOpsReply::SubscriptionRunsLoaded {
                        subscription_id,
                        runs,
                    }
                }
                Err(err) => SubscriptionOpsReply::Failed {
                    provider_id: None,
                    error: UiError::from(err),
                },
            }
        }
    }
}

pub async fn execute_route_work<B: ManagementBackend>(
    backend: &B,
    work: RouteOpsWork,
) -> RouteOpsReply {
    match work {
        RouteOpsWork::ListRoutes { .. } => match backend.list_routes().await {
            Ok(list) => RouteOpsReply::RoutesLoaded {
                catalog: wire_route_list_to_catalog(list),
            },
            Err(err) => RouteOpsReply::Failed {
                subscription_id: None,
                error: UiError::from(err),
            },
        },
        RouteOpsWork::SubscribeFeed {
            subscription_id,
            url,
            first_port,
            fetch_route,
            ..
        } => {
            match backend
                .subscribe_routes(RouteSubscribe {
                    subscription_id: subscription_id.clone(),
                    url,
                    first_port,
                    route: route_choice_to_wire(&fetch_route).into(),
                    ..Default::default()
                })
                .await
            {
                Ok(()) => RouteOpsReply::MutationSucceeded {
                    subscription_id: Some(subscription_id),
                },
                Err(err) => RouteOpsReply::Failed {
                    subscription_id: Some(subscription_id),
                    error: UiError::from(err),
                },
            }
        }
        RouteOpsWork::ImportFeed {
            subscription_id,
            url,
            content,
            first_port,
            ..
        } => {
            match backend
                .import_routes(RouteImport {
                    subscription_id: subscription_id.clone(),
                    url,
                    content,
                    first_port,
                    ..Default::default()
                })
                .await
            {
                Ok(()) => RouteOpsReply::MutationSucceeded {
                    subscription_id: Some(subscription_id),
                },
                Err(err) => RouteOpsReply::Failed {
                    subscription_id: Some(subscription_id),
                    error: UiError::from(err),
                },
            }
        }
        RouteOpsWork::RefreshFeed {
            subscription_id,
            fetch_route,
            ..
        } => {
            match backend
                .refresh_routes(RouteRefresh {
                    subscription_id: subscription_id.clone(),
                    route: route_choice_to_wire(&fetch_route).into(),
                    ..Default::default()
                })
                .await
            {
                Ok(()) => RouteOpsReply::MutationSucceeded {
                    subscription_id: Some(subscription_id),
                },
                Err(err) => RouteOpsReply::Failed {
                    subscription_id: Some(subscription_id),
                    error: UiError::from(err),
                },
            }
        }
        RouteOpsWork::EnableNode {
            route_node_id,
            enabled,
            ..
        } => {
            match backend
                .enable_route(RouteEnable {
                    node_id: route_node_id,
                    enabled,
                    ..Default::default()
                })
                .await
            {
                Ok(()) => RouteOpsReply::MutationSucceeded {
                    subscription_id: None,
                },
                Err(err) => RouteOpsReply::Failed {
                    subscription_id: None,
                    error: UiError::from(err),
                },
            }
        }
        RouteOpsWork::PutPool { pool, .. } => {
            match backend
                .put_route_pool(RoutePool {
                    id: pool.id,
                    node_ids: pool.node_ids,
                    selected_node: pool.selected_node,
                    ..Default::default()
                })
                .await
            {
                Ok(()) => RouteOpsReply::MutationSucceeded {
                    subscription_id: None,
                },
                Err(err) => RouteOpsReply::Failed {
                    subscription_id: None,
                    error: UiError::from(err),
                },
            }
        }
    }
}

type ActiveJobWatches = Arc<Mutex<BTreeMap<JobObservationKey, (CancellationToken, TaskHandle<()>)>>>;

/// Live driver coordinating `SubscriptionOps`, `RouteOps`, and `ActivitySession` against
/// any `ManagementBackend` (local direct `Arc<Management>` or Connect IPC/HTTPS client).
pub struct ManagementOpsDriver<B: ManagementBackend> {
    backend: Arc<B>,
    library: Option<Arc<Library>>,
    subscriptions: Engine<SubscriptionOps>,
    routes: Engine<RouteOps>,
    activity: Arc<Engine<ActivitySession>>,
    watches: ActiveJobWatches,
}

impl<B: ManagementBackend> ManagementOpsDriver<B> {
    pub fn start(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        backend: Arc<B>,
        library: Option<Arc<Library>>,
    ) -> Result<Self, ActorError> {
        let node_id = node_id.into();
        let workspace_id = workspace_id.into();

        let sub_backend = backend.clone();
        let subscriptions = Engine::start(
            SubscriptionOps::new(node_id.clone(), workspace_id.clone()),
            move |work| {
                let b = sub_backend.clone();
                async move { execute_subscription_work(&*b, work).await }
            },
        )?;

        let route_backend = backend.clone();
        let routes = Engine::start(RouteOps::new(node_id.clone()), move |work| {
            let b = route_backend.clone();
            async move { execute_route_work(&*b, work).await }
        })?;

        let watches: ActiveJobWatches = Arc::new(Mutex::new(BTreeMap::new()));
        let act_backend = backend.clone();
        let act_library = library.clone();
        let act_node_id = node_id.clone();
        let act_watches = watches.clone();
        let activity_slot: Arc<Mutex<Option<Arc<Engine<ActivitySession>>>>> =
            Arc::new(Mutex::new(None));
        let activity_slot_driver = activity_slot.clone();

        let activity = Arc::new(Engine::start(
            ActivitySession::new(node_id, workspace_id),
            move |work| {
                let b = act_backend.clone();
                let lib = act_library.clone();
                let nid = act_node_id.clone();
                let wmap = act_watches.clone();
                let eng_slot = activity_slot_driver.clone();
                async move {
                    match work {
                        ActivityWork::ListJobs {
                            workspace_id,
                            status_filter,
                            provider_filter,
                            after,
                            limit,
                            ..
                        } => {
                            let append = !after.is_empty();
                            match b
                                .list_jobs(JobPage {
                                    after,
                                    limit,
                                    state: status_filter,
                                    provider_id: provider_filter,
                                    workspace_id: Some(workspace_id),
                                    ..Default::default()
                                })
                                .await
                            {
                                Ok(resp) => ActivityReply::JobsLoaded {
                                    jobs: resp
                                        .jobs
                                        .into_iter()
                                        .map(|j| wire_job_to_row(&nid, j))
                                        .collect(),
                                    next_cursor: (!resp.next.is_empty()).then_some(resp.next),
                                    append,
                                },
                                Err(err) => ActivityReply::Failed {
                                    error: UiError::from(err),
                                },
                            }
                        }
                        ActivityWork::StartWatchJobProgress { key } => {
                            let cancel = CancellationToken::new();
                            let watch_cancel = cancel.clone();
                            let watch_key = key.clone();
                            let watch_backend = b.clone();
                            let engine_opt = eng_slot.lock().unwrap().clone();
                            let handle = rust_runtime::spawn(async move {
                                let Some(engine) = engine_opt else {
                                    return;
                                };
                                let stream_res = watch_backend
                                    .watch_job_progress(JobKey {
                                        command_id: watch_key.run_command_id.clone(),
                                        workspace_id: Some(watch_key.workspace_id.clone()),
                                        ..Default::default()
                                    })
                                    .await;
                                let mut stream = match stream_res {
                                    Ok(s) => s,
                                    Err(_) => {
                                        let _ = engine
                                            .dispatch(ActivityIntent::StreamDisconnected {
                                                key: watch_key,
                                            })
                                            .await;
                                        return;
                                    }
                                };
                                use futures::StreamExt;
                                let mut last_status: Option<ObservationLifecycleStatus> = None;
                                loop {
                                    tokio::select! {
                                        biased;
                                        _ = watch_cancel.cancelled() => break,
                                        item = stream.next() => {
                                            match item {
                                                Some(Ok(frame)) => {
                                                    let (obs_status, progress, targets) =
                                                        wire_job_progress_to_view(frame);
                                                    last_status = Some(obs_status);
                                                    let _ = engine
                                                        .dispatch(ActivityIntent::ReceiveProgressFrame {
                                                            key: watch_key.clone(),
                                                            progress: Box::new(progress),
                                                            active_targets: targets,
                                                        })
                                                        .await;
                                                }
                                                None => {
                                                    // Distinguish normal observation completion
                                                    // (`Completed` / `InactiveUnobserved`) from
                                                    // unexpected disconnect during `Live` (P1-13)!
                                                    match last_status {
                                                        Some(
                                                            status @ (ObservationLifecycleStatus::Completed
                                                            | ObservationLifecycleStatus::InactiveUnobserved),
                                                        ) => {
                                                            let _ = engine
                                                                .dispatch(
                                                                    ActivityIntent::StreamCompleted {
                                                                        key: watch_key,
                                                                        status,
                                                                    },
                                                                )
                                                                .await;
                                                        }
                                                        _ => {
                                                            let _ = engine
                                                                .dispatch(
                                                                    ActivityIntent::StreamDisconnected {
                                                                        key: watch_key,
                                                                    },
                                                                )
                                                                .await;
                                                        }
                                                    }
                                                    break;
                                                }
                                                Some(Err(_)) => {
                                                    let _ = engine
                                                        .dispatch(ActivityIntent::StreamDisconnected {
                                                            key: watch_key,
                                                        })
                                                        .await;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                            });
                            if let Some((old_cancel, _)) =
                                wmap.lock().unwrap().insert(key.clone(), (cancel, handle))
                            {
                                old_cancel.cancel();
                            }
                            ActivityReply::WatchAcknowledged { key }
                        }
                        ActivityWork::StopWatchJobProgress { key } => {
                            if let Some((cancel, _)) = wmap.lock().unwrap().remove(&key) {
                                cancel.cancel();
                            }
                            ActivityReply::WatchAcknowledged { key }
                        }
                        ActivityWork::ReadDurableJobState { key } => {
                            match b
                                .get_job(JobKey {
                                    command_id: key.run_command_id.clone(),
                                    workspace_id: Some(key.workspace_id.clone()),
                                    ..Default::default()
                                })
                                .await
                            {
                                Ok(job) => ActivityReply::DurableJobLoaded {
                                    key,
                                    job: Box::new(wire_job_to_row(&nid, job)),
                                },
                                Err(err) => ActivityReply::Failed {
                                    error: UiError::from(err),
                                },
                            }
                        }
                        ActivityWork::ListJobTargets {
                            workspace_id,
                            run_command_id,
                            after_target_key,
                            limit,
                        } => {
                            let append = !after_target_key.is_empty();
                            match b
                                .list_job_targets(ListJobTargetsRequest {
                                    command_id: run_command_id.clone(),
                                    after_target_key,
                                    limit,
                                    filter: JobTargetFilter::All.into(),
                                    workspace_id: Some(workspace_id),
                                    ..Default::default()
                                })
                                .await
                            {
                                Ok(resp) => ActivityReply::TargetsLoaded {
                                    run_command_id,
                                    targets: resp
                                        .targets
                                        .into_iter()
                                        .map(wire_job_target_to_row)
                                        .collect(),
                                    next_target_key: (!resp.next_target_key.is_empty())
                                        .then_some(resp.next_target_key),
                                    append,
                                },
                                Err(err) => ActivityReply::Failed {
                                    error: UiError::from(err),
                                },
                            }
                        }
                        ActivityWork::PauseJob {
                            workspace_id,
                            run_command_id,
                        } => {
                            match b
                                .pause_job(JobKey {
                                    command_id: run_command_id,
                                    workspace_id: Some(workspace_id),
                                    ..Default::default()
                                })
                                .await
                            {
                                Ok(job) => ActivityReply::JobControlApplied {
                                    job: Box::new(wire_job_to_row(&nid, job)),
                                },
                                Err(err) => ActivityReply::Failed {
                                    error: UiError::from(err),
                                },
                            }
                        }
                        ActivityWork::ResumeJob { .. } => ActivityReply::Failed {
                            error: UiError::unsupported("job resume requires host start parameters"),
                        },
                        ActivityWork::CancelJob {
                            workspace_id,
                            run_command_id,
                        } => {
                            match b
                                .cancel_job(JobKey {
                                    command_id: run_command_id,
                                    workspace_id: Some(workspace_id),
                                    ..Default::default()
                                })
                                .await
                            {
                                Ok(job) => ActivityReply::JobControlApplied {
                                    job: Box::new(wire_job_to_row(&nid, job)),
                                },
                                Err(err) => ActivityReply::Failed {
                                    error: UiError::from(err),
                                },
                            }
                        }
                        ActivityWork::ListJobResults {
                            workspace_id,
                            run_command_id,
                            after,
                            limit,
                        } => {
                            match b
                                .list_job_results(MappingPage {
                                    command_id: run_command_id.clone(),
                                    after,
                                    limit,
                                    workspace_id: Some(workspace_id),
                                    ..Default::default()
                                })
                                .await
                            {
                                Ok(resp) => {
                                    let (coverage, entries, summary, next_cursor) =
                                        wire_job_results_to_entries(resp);
                                    let local_visible_files = if let Some(library) = &lib {
                                        let mut check_ids = BTreeSet::new();
                                        for e in &entries {
                                            if let Some(fid) = &e.file_id {
                                                check_ids.insert(fid.clone());
                                            }
                                        }
                                        if let Some(sum) = &summary {
                                            for fid in &sum.imported_file_ids {
                                                check_ids.insert(fid.clone());
                                            }
                                        }
                                        let mut visible = BTreeSet::new();
                                        for fid in check_ids {
                                            if library.get(fid.clone()).await.is_ok() {
                                                visible.insert(fid);
                                            }
                                        }
                                        Some(visible)
                                    } else {
                                        None
                                    };
                                    ActivityReply::JobResultsLoaded {
                                        run_command_id,
                                        coverage,
                                        entries,
                                        summary,
                                        next_cursor,
                                        local_visible_files,
                                    }
                                }
                                Err(err) => ActivityReply::Failed {
                                    error: UiError::from(err),
                                },
                            }
                        }
                        ActivityWork::CheckLocalFileVisibility {
                            run_command_id,
                            file_ids,
                            ..
                        } => {
                            let mut visible_file_to_works: BTreeMap<String, Vec<String>> =
                                BTreeMap::new();
                            if let Some(library) = &lib {
                                for fid in file_ids {
                                    let hit = SearchHit {
                                        item_id: fid.clone(),
                                        kind: SearchKind::File,
                                        title: String::new(),
                                        field: SearchField::FileName,
                                        matched_as: SearchMatch::Exact,
                                        snippet: String::new(),
                                    };
                                    if let Ok(ResolvedSearchHit::File { work_bindings, .. }) =
                                        library
                                            .catalog()
                                            .resolve_search_hit_checked(
                                                &hit,
                                                &ItemQueryScope::All,
                                                None,
                                                None,
                                            )
                                            .await
                                    {
                                        let work_ids = work_bindings
                                            .into_iter()
                                            .map(|b| b.work_id)
                                            .collect();
                                        visible_file_to_works.insert(fid, work_ids);
                                    }
                                }
                            }
                            ActivityReply::LocalFileVisibilityChecked {
                                run_command_id,
                                visible_file_to_works,
                            }
                        }
                    }
                }
            },
        )?);
        *activity_slot.lock().unwrap() = Some(activity.clone());

        Ok(Self {
            backend,
            library,
            subscriptions,
            routes,
            activity,
            watches,
        })
    }

    pub fn backend(&self) -> &Arc<B> {
        &self.backend
    }

    pub fn library(&self) -> Option<&Arc<Library>> {
        self.library.as_ref()
    }

    pub async fn dispatch_subscription(
        &self,
        intent: SubscriptionOpsIntent,
    ) -> Result<(), ActorError> {
        self.subscriptions.dispatch(intent).await
    }

    pub fn subscription_snapshot(&self) -> Option<Published<SubscriptionOpsSnapshot>> {
        self.subscriptions.snapshot()
    }

    pub fn subscription_updates(
        &self,
    ) -> BoxStream<'static, Result<Published<SubscriptionOpsSnapshot>, ActorError>> {
        self.subscriptions.updates()
    }

    pub async fn dispatch_route(&self, intent: RouteOpsIntent) -> Result<(), ActorError> {
        self.routes.dispatch(intent).await
    }

    pub fn route_snapshot(&self) -> Option<Published<RouteOpsSnapshot>> {
        self.routes.snapshot()
    }

    pub fn route_updates(
        &self,
    ) -> BoxStream<'static, Result<Published<RouteOpsSnapshot>, ActorError>> {
        self.routes.updates()
    }

    pub async fn dispatch_activity(&self, intent: ActivityIntent) -> Result<(), ActorError> {
        self.activity.dispatch(intent).await
    }

    pub fn activity_snapshot(&self) -> Option<Published<ActivitySnapshot>> {
        self.activity.snapshot()
    }

    pub fn activity_updates(
        &self,
    ) -> BoxStream<'static, Result<Published<ActivitySnapshot>, ActorError>> {
        self.activity.updates()
    }

    /// Gracefully shut down UI engines and cancel observation streams WITHOUT cancelling any backend jobs!
    pub async fn close(self) -> Result<(), ActorError> {
        let handles: Vec<(CancellationToken, TaskHandle<()>)> =
            std::mem::take(&mut *self.watches.lock().unwrap())
                .into_values()
                .collect();
        for (cancel, _) in &handles {
            cancel.cancel();
        }
        for (_, handle) in handles {
            handle.cancel();
            let _ = handle.wait().await;
        }
        let _ = self.subscriptions.dispatch(SubscriptionOpsIntent::Close).await;
        let _ = self.routes.dispatch(RouteOpsIntent::Close).await;
        let _ = self.activity.dispatch(ActivityIntent::Close).await;
        self.subscriptions.shutdown().await?;
        self.routes.shutdown().await?;
        self.activity.shutdown().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::UiErrorCode;
    use futures::StreamExt;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::sync::oneshot;
    use trove_core::library::catalog::{
        ExternalId, SubscriptionConfig, SubscriptionFilters, SubscriptionKind, SubscriptionRoute,
    };

    struct StubManagementBackend {
        run_now_error: Option<ConnectError>,
        watch_opened_once: AtomicBool,
        watch_eof_tx: Mutex<Option<oneshot::Sender<()>>>,
        list_jobs_reply: Mutex<Vec<Job>>,
    }

    impl StubManagementBackend {
        fn new(watch_eof_tx: Option<oneshot::Sender<()>>) -> Self {
            Self {
                run_now_error: None,
                watch_opened_once: AtomicBool::new(false),
                watch_eof_tx: Mutex::new(watch_eof_tx),
                list_jobs_reply: Mutex::new(Vec::new()),
            }
        }
    }

    impl ManagementBackend for StubManagementBackend {
        fn list_provider_groups(
            &self,
            _req: ListSubscriptionProviderGroupsRequest,
        ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
            Box::pin(async { Ok(api::SubscriptionProviderGroups::default()) })
        }

        fn list_subscriptions(
            &self,
            _req: ListSubscriptionsRequest,
        ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
            Box::pin(async { Ok(api::SubscriptionEntries::default()) })
        }

        fn ensure_subscription(
            &self,
            _req: EnsureSubscriptionRequest,
        ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn update_subscription(
            &self,
            _req: UpdateSubscriptionRequest,
        ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn set_subscription_enabled(
            &self,
            _req: SetSubscriptionEnabledRequest,
        ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn run_subscription_now(
            &self,
            _req: RunSubscriptionNowRequest,
        ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
            let err = self
                .run_now_error
                .clone()
                .unwrap_or_else(|| ConnectError::unimplemented("stub"));
            Box::pin(async move { Err(err) })
        }

        fn preview_paid_subscriptions(
            &self,
            _req: PaidSubscriptionPreviewRequest,
        ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn apply_paid_subscription_sync(
            &self,
            _req: ApplyPaidSubscriptionSyncRequest,
        ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>> {
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn list_subscription_runs(
            &self,
            _req: SubscriptionHistoryRequest,
        ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>> {
            Box::pin(async { Ok(api::SubscriptionHistory::default()) })
        }

        fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>> {
            Box::pin(async { Ok(RouteList::default()) })
        }

        fn enable_route(&self, _req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async { Ok(()) })
        }

        fn put_route_pool(&self, _req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async { Ok(()) })
        }

        fn import_routes(&self, _req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async { Ok(()) })
        }

        fn subscribe_routes(
            &self,
            _req: RouteSubscribe,
        ) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async { Ok(()) })
        }

        fn refresh_routes(&self, _req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async { Ok(()) })
        }

        fn list_jobs(&self, _req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
            let jobs = self.list_jobs_reply.lock().unwrap().clone();
            Box::pin(async move {
                Ok(api::Jobs {
                    jobs,
                    ..Default::default()
                })
            })
        }

        fn get_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            // If `StreamDisconnected` had erroneously fired on an `InactiveUnobserved` EOF,
            // `ReadDurableJobState` would call `get_job` and surface this error on snapshot.
            Box::pin(async {
                Err(ConnectError::internal(
                    "get_job must not be triggered after InactiveUnobserved EOF",
                ))
            })
        }

        fn pause_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn cancel_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn list_job_targets(
            &self,
            _req: ListJobTargetsRequest,
        ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>> {
            Box::pin(async { Ok(api::ListJobTargetsResponse::default()) })
        }

        fn list_job_results(
            &self,
            _req: MappingPage,
        ) -> BoxFuture<'_, Result<JobResults, ConnectError>> {
            Box::pin(async { Ok(JobResults::default()) })
        }

        fn watch_job_progress(
            &self,
            req: JobKey,
        ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>
        {
            let already_opened = self.watch_opened_once.swap(true, Ordering::SeqCst);
            let eof_tx = self.watch_eof_tx.lock().unwrap().take();
            Box::pin(async move {
                if already_opened {
                    return Err(ConnectError::internal(
                        "watch_job_progress must not loop after InactiveUnobserved EOF",
                    ));
                }
                let frame = JobProgress {
                    command_id: req.command_id,
                    state: TaskState::Paused.into(),
                    observation_status: ProgressObservationStatus::InactiveUnobserved.into(),
                    attempt: Some(1),
                    generation: 1,
                    sequence: 1,
                    stage_instance: 1,
                    observation_id: Some("obs-inactive-1".into()),
                    ..Default::default()
                };
                let stream = futures::stream::unfold(
                    (Some(frame), eof_tx),
                    |(mut next_frame, mut tx)| async move {
                        if let Some(f) = next_frame.take() {
                            return Some((Ok(f), (None, tx)));
                        }
                        if let Some(sender) = tx.take() {
                            let _ = sender.send(());
                        }
                        None
                    },
                );
                Ok(Box::pin(stream) as BoxStream<'static, Result<JobProgress, ConnectError>>)
            })
        }
    }

    #[test]
    fn wire_subscription_settled_run_never_falls_back_to_active_last_run() {
        let draft = SubscriptionDraft {
            kind: SubscriptionKind::PublicIdentity,
            title: "Creator".into(),
            external_id: ExternalId {
                namespace: "creator".into(),
                value: "c-1".into(),
            },
            source_provider: "provider-a".into(),
            config: SubscriptionConfig {
                enabled: true,
                interval_secs: 3600,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: "node-1".into(),
                parent_item_id: None,
                account_ref: None,
                initial_window: None,
            },
        };
        let entry = SubscriptionEntry {
            key: SubscriptionKey {
                workspace_id: "ws-1".into(),
                item_id: "sub-first-run".into(),
                ..Default::default()
            }
            .into(),
            revision: 2,
            draft_json: serde_json::to_vec(&draft).unwrap(),
            active_run_command_id: Some("run-active-1".into()),
            last_run: SubscriptionLastRun {
                command_id: "run-active-1".into(),
                started_at_ms: 1000,
                finished_at_ms: None,
                state: "running".into(),
                published: 0,
                failed: 0,
                skipped: 0,
                projection_quarantined: 0,
                diagnostic_label: None,
                ..Default::default()
            }
            .into(),
            last_settled_run: Default::default(),
            ..Default::default()
        };

        let row = wire_subscription_entry_to_row(entry).unwrap();
        assert_eq!(row.active_run_command_id.as_deref(), Some("run-active-1"));
        assert!(
            row.last_settled_run.is_none(),
            "active first run in `last_run` MUST NEVER populate `last_settled_run` (P1-22)!"
        );
    }

    #[test]
    fn wire_job_keeps_durable_revision_separate_from_live_generation() {
        let job = Job {
            command_id: "job-high-rev".into(),
            workspace_id: "ws-1".into(),
            provider_id: "provider-a".into(),
            state: "running".into(),
            revision: Some(10),
            attempt: Some(1),
            ..Default::default()
        };
        let row = wire_job_to_row("node-1", job);
        assert_eq!(row.durable_revision, Some(10));
        assert_eq!(
            row.progress.watermark.generation, 0,
            "durable revision MUST NOT initialize live observation generation (P1-12)!"
        );
    }

    #[test]
    fn wire_job_results_maps_authoritative_summary_and_all_work_ids() {
        let wire = JobResults {
            coverage: "complete".into(),
            summary: JobResultsSummary {
                processed_count: 125,
                added_projected_files: 1,
                updated_projected_files: 0,
                imported_file_count: 1,
                imported_work_count: 2,
                unchanged_count: 0,
                confirmed_skip_count: 119,
                skipped_count: 119,
                failed_count: 5,
                quarantined_count: 0,
                directory_count: 0,
                missing_mapping_count: 0,
                total_targets: 125,
                results_expired: false,
                imported_file_ids: vec!["file-multi".into()],
                imported_work_ids: vec!["work-a".into(), "work-b".into()],
                ..Default::default()
            }
            .into(),
            results: vec![JobResult {
                target_key: "t-multi".into(),
                outcome: "added".into(),
                outcome_kind: api::JobResultOutcome::Added.into(),
                projected: true,
                file_id: Some("file-multi".into()),
                work_id: Some("work-a".into()),
                work_ids: vec!["work-a".into(), "work-b".into()],
                ..Default::default()
            }],
            ..Default::default()
        };

        let (coverage, entries, summary, next) = wire_job_results_to_entries(wire);
        assert_eq!(coverage, ResultsCoverage::Complete);
        assert!(next.is_none());
        let sum = summary.expect("authoritative summary must be transported");
        assert_eq!(sum.confirmed_skip_count, 119);
        assert_eq!(sum.failed_count, 5);
        assert_eq!(sum.total_targets, 125);
        assert_eq!(sum.imported_file_count, 1);
        assert_eq!(sum.imported_work_count, 2);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].work_ids, vec!["work-a", "work-b"]);
    }

    #[tokio::test]
    async fn execute_subscription_work_returns_run_now_failed_on_error() {
        let mut backend = StubManagementBackend::new(None);
        backend.run_now_error = Some(ConnectError::failed_precondition("subscription disabled"));

        let reply = execute_subscription_work(
            &backend,
            SubscriptionOpsWork::RunSubscriptionNow {
                workspace_id: "ws-1".into(),
                subscription_id: "sub-1".into(),
                request_id: "req-1".into(),
                expected_revision: 3,
                defer: true,
                query: false,
                cancel: false,
            },
        )
        .await;
        match reply {
            SubscriptionOpsReply::RunNowFailed {
                subscription_id,
                request_id,
                error,
            } => {
                assert_eq!(subscription_id, "sub-1");
                assert_eq!(request_id, "req-1");
                assert_eq!(error.code, UiErrorCode::FailedPrecondition);
            }
            other => panic!("expected RunNowFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn management_driver_inactive_unobserved_eof_completes_without_get_job_or_rewatch() {
        let (eof_tx, eof_rx) = oneshot::channel();
        let backend = Arc::new(StubManagementBackend::new(Some(eof_tx)));
        backend.list_jobs_reply.lock().unwrap().push(Job {
            command_id: "job-paused-eof".into(),
            workspace_id: "ws-1".into(),
            provider_id: "provider-a".into(),
            state: "paused".into(),
            revision: Some(3),
            attempt: Some(1),
            ..Default::default()
        });
        let driver = ManagementOpsDriver::start("node-1", "ws-1", backend, None).unwrap();
        let mut updates = driver.activity_updates();

        let key = JobObservationKey {
            node_id: "node-1".into(),
            workspace_id: "ws-1".into(),
            namespace: "trove".into(),
            run_command_id: "job-paused-eof".into(),
        };
        driver
            .dispatch_activity(ActivityIntent::AcquireObservation {
                key,
                observer_id: "jobs-panel".into(),
            })
            .await
            .unwrap();

        // Wait deterministically for the `InactiveUnobserved` progress frame to arrive
        // and for the watch stream to reach EOF.
        let frame_snap = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = updates.next().await {
                let snap = item.unwrap().view;
                if snap.jobs.iter().any(|j| {
                    j.run_command_id == "job-paused-eof"
                        && j.progress.observation_status
                            == ObservationLifecycleStatus::InactiveUnobserved
                }) {
                    return snap;
                }
            }
            panic!("activity stream closed before InactiveUnobserved frame arrived");
        })
        .await
        .unwrap();
        assert!(frame_snap.last_error.is_none());

        // Wait until the stream actually yields EOF, then synchronize through the actor queue
        // via `LoadJobs` (barrier) and `TickStaleness` so `StreamCompleted` has been processed!
        tokio::time::timeout(Duration::from_secs(5), eof_rx)
            .await
            .unwrap()
            .unwrap();
        driver
            .dispatch_activity(ActivityIntent::LoadJobs {
                status_filter: None,
                provider_filter: None,
                reset: false,
            })
            .await
            .unwrap();
        driver
            .dispatch_activity(ActivityIntent::TickStaleness)
            .await
            .unwrap();

        let settled = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = updates.next().await {
                let snap = item.unwrap().view;
                if !snap.loading {
                    return snap;
                }
            }
            panic!("activity stream closed before LoadJobs barrier settled");
        })
        .await
        .unwrap();

        assert!(
            settled.last_error.is_none(),
            "InactiveUnobserved EOF MUST NOT invoke get_job or re-open watch_job_progress: {:?}",
            settled.last_error
        );
        let job = settled
            .jobs
            .iter()
            .find(|j| j.run_command_id == "job-paused-eof")
            .unwrap();
        assert_eq!(
            job.progress.observation_status,
            ObservationLifecycleStatus::InactiveUnobserved
        );
        assert!(!job.progress.observation_stale);

        driver.close().await.unwrap();
    }
}
