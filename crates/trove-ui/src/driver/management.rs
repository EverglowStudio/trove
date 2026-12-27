//! Portable live `ManagementOpsDriver` bridging `SubscriptionOps`, `RouteOps`, and
//! `ActivitySession` to `trove_management::Management` (local direct on Unix) or any
//! `trove_management::api::ManagementServiceClient<T>` (Connect IPC, native HTTPS, or
//! security-hardened browser Fetch on `wasm32`).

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
        SettledRunSummary, StageMeterView, SubscriptionLiveProgress, SubscriptionOps,
        SubscriptionOpsIntent, SubscriptionOpsReply, SubscriptionOpsSnapshot, SubscriptionOpsWork,
        SubscriptionRowState, TotalKind, WaitingReason, mask_route_subscription_label,
    },
};
use connectrpc::client::ClientTransport;
use http_body::Body as HttpBody;
use rust_runtime::{
    BoxFuture, CancellationToken, SendOutsideWasm, SyncOutsideWasm, TaskHandle,
};
use rust_state::{ActorError, BoxStream, Change, Engine, Inbox, ListUpdate, Published};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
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
    MappingPage, Mutation, Page, PaidSubscriptionPreview, PaidSubscriptionPreviewRequest,
    ProgressObservationStatus, ProgressWaitingReason, Receipt, Record, Records, RemoteKey,
    RouteChoice, RouteEnable, RouteImport, RouteList, RoutePool, RouteRefresh, RouteSubscribe,
    RunSubscriptionNowReceipt, RunSubscriptionNowRequest, SetSubscriptionEnabledRequest,
    StageMetering, StatusDigest, StatusDigestRequest, SubscriptionCapabilities,
    SubscriptionCapabilitiesRequest, SubscriptionEntry, SubscriptionHistoryRequest,
    SubscriptionKey, SubscriptionLastRun, SubscriptionProviderGroup, SubscriptionProviderRoute,
    TaskPhase, TaskState, TaskTotalKind, TaskUnit, UpdateSubscriptionRequest, record, route_choice,
};
use weft_core::{ConnectError, ErrorCode};

/// Unified async backend trait abstracting direct `Arc<Management>` (Unix) and
/// Connect RPC clients across native and `wasm32` targets.
pub trait ManagementBackend: SendOutsideWasm + SyncOutsideWasm + 'static {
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
    fn resume_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async { Err(ConnectError::unimplemented("resume_job")) })
    }
    fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>>;
    fn list_job_targets(
        &self,
        req: ListJobTargetsRequest,
    ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>>;
    fn list_job_results(&self, req: MappingPage)
    -> BoxFuture<'_, Result<JobResults, ConnectError>>;

    /// Open a live progress stream for one `(workspace_id, run_command_id)`.
    fn watch_job_progress(
        &self,
        req: JobKey,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>;

    /// A Library-backed client also uses the node and namespace to scope
    /// the local subscription. The wire JobKey only carries workspace and command.
    fn watch_activity_progress(
        &self,
        key: JobObservationKey,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>
    {
        self.watch_job_progress(JobKey {
            command_id: key.run_command_id,
            workspace_id: Some(key.workspace_id),
            ..Default::default()
        })
    }

    /// Query node status digest (Wave 3B P1 #7).
    fn get_status_digest(
        &self,
        _req: StatusDigestRequest,
    ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
        Box::pin(async { Err(ConnectError::unimplemented("get_status_digest")) })
    }

    /// Query authoritative subscription capabilities including executor `node_id` (Wave 3B P1 #7).
    fn get_subscription_capabilities(
        &self,
        _req: SubscriptionCapabilitiesRequest,
    ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
        Box::pin(async { Err(ConnectError::unimplemented("get_subscription_capabilities")) })
    }

    /// Persist one management store record mutation (e.g. `SubscriptionProviderRoute`, Wave 3B P1 #13).
    fn mutate(&self, _req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
        Box::pin(async { Err(ConnectError::unimplemented("mutate")) })
    }

    /// Look up one management store record by remote identity key (Wave 3B P1 #13).
    fn lookup_remote(&self, _req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
        Box::pin(async { Err(ConnectError::unimplemented("lookup_remote")) })
    }

    /// List management store records by kind/workspace (Wave 3B P1 #13).
    fn list_records(&self, _req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
        Box::pin(async { Err(ConnectError::unimplemented("list_records")) })
    }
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

    fn resume_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .resume_in_workspace(&req.command_id, req.workspace_id.as_deref())
                .await
                .map_err(|e| mgmt_err(e, "resume_job"))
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
            let boxed: BoxStream<'static, Result<JobProgress, ConnectError>> =
                Box::pin(futures::stream::unfold(stream, |mut s| async move {
                    let frame = s.message().await?;
                    Some((Ok(frame), s))
                }));
            Ok(boxed)
        })
    }

    fn get_subscription_capabilities(
        &self,
        req: SubscriptionCapabilitiesRequest,
    ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .subscription_capabilities(req)
                .await
                .map_err(|e| mgmt_err(e, "get_subscription_capabilities"))
        })
    }

    fn mutate(&self, req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .store
                .mutate(req)
                .await
                .map_err(|e| mgmt_err(e, "mutate"))
        })
    }

    fn lookup_remote(&self, req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .store
                .lookup_remote(req)
                .await
                .map_err(|e| mgmt_err(e, "lookup_remote"))
        })
    }

    fn list_records(&self, req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
        Box::pin(async move {
            self.as_ref()
                .store
                .list(req)
                .await
                .map_err(|e| mgmt_err(e, "list_records"))
        })
    }
}

fn redact_connect_err(err: ConnectError) -> ConnectError {
    super::management_fetch::redact_management_connect_error(&err)
}

impl<T> ManagementBackend for ManagementServiceClient<T>
where
    T: ClientTransport,
    T::ResponseBody: Unpin,
    <T::ResponseBody as HttpBody>::Error: fmt::Display,
{
    fn list_provider_groups(
        &self,
        req: ListSubscriptionProviderGroupsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
        Box::pin(async move {
            Ok(
                ManagementServiceClient::list_subscription_provider_groups(self, req)
                    .await
                    .map_err(redact_connect_err)?
                    .into_owned(),
            )
        })
    }

    fn list_subscriptions(
        &self,
        req: ListSubscriptionsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_subscriptions(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn ensure_subscription(
        &self,
        req: EnsureSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::ensure_subscription(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn update_subscription(
        &self,
        req: UpdateSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::update_subscription(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn set_subscription_enabled(
        &self,
        req: SetSubscriptionEnabledRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::set_subscription_enabled(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn run_subscription_now(
        &self,
        req: RunSubscriptionNowRequest,
    ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::run_subscription_now(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn preview_paid_subscriptions(
        &self,
        req: PaidSubscriptionPreviewRequest,
    ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
        Box::pin(async move {
            Ok(
                ManagementServiceClient::preview_paid_subscriptions(self, req)
                    .await
                    .map_err(redact_connect_err)?
                    .into_owned(),
            )
        })
    }

    fn apply_paid_subscription_sync(
        &self,
        req: ApplyPaidSubscriptionSyncRequest,
    ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>> {
        Box::pin(async move {
            Ok(
                ManagementServiceClient::apply_paid_subscription_sync(self, req)
                    .await
                    .map_err(redact_connect_err)?
                    .into_owned(),
            )
        })
    }

    fn list_subscription_runs(
        &self,
        req: SubscriptionHistoryRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_subscription_runs(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>> {
        Box::pin(async move {
            Ok(
                ManagementServiceClient::list_routes(self, api::Empty::default())
                    .await
                    .map_err(redact_connect_err)?
                    .into_owned(),
            )
        })
    }

    fn enable_route(&self, req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::enable_route(self, req)
                .await
                .map_err(redact_connect_err)?;
            Ok(())
        })
    }

    fn put_route_pool(&self, req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::put_route_pool(self, req)
                .await
                .map_err(redact_connect_err)?;
            Ok(())
        })
    }

    fn import_routes(&self, req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::import_routes(self, req)
                .await
                .map_err(redact_connect_err)?;
            Ok(())
        })
    }

    fn subscribe_routes(&self, req: RouteSubscribe) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::subscribe_routes(self, req)
                .await
                .map_err(redact_connect_err)?;
            Ok(())
        })
    }

    fn refresh_routes(&self, req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            let _ = ManagementServiceClient::refresh_routes(self, req)
                .await
                .map_err(redact_connect_err)?;
            Ok(())
        })
    }

    fn list_jobs(&self, req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_jobs(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::get_job(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn pause_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::pause_job(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn resume_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::resume_job(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::cancel_job(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn list_job_targets(
        &self,
        req: ListJobTargetsRequest,
    ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_job_targets(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn list_job_results(
        &self,
        req: MappingPage,
    ) -> BoxFuture<'_, Result<JobResults, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list_job_results(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn watch_job_progress(
        &self,
        req: JobKey,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>
    {
        Box::pin(async move {
            let stream = ManagementServiceClient::watch_job_progress(self, req)
                .await
                .map_err(redact_connect_err)?;
            let boxed: BoxStream<'static, Result<JobProgress, ConnectError>> =
                Box::pin(futures::stream::unfold(stream, |mut s| async move {
                    match s.message().await {
                        Ok(Some(view)) => Some((Ok(view.to_owned_message()), s)),
                        Ok(None) => None,
                        Err(err) => Some((Err(redact_connect_err(err)), s)),
                    }
                }));
            Ok(boxed)
        })
    }

    fn get_status_digest(
        &self,
        req: StatusDigestRequest,
    ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::get_status_digest(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn get_subscription_capabilities(
        &self,
        req: SubscriptionCapabilitiesRequest,
    ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
        Box::pin(async move {
            Ok(
                ManagementServiceClient::get_subscription_capabilities(self, req)
                    .await
                    .map_err(redact_connect_err)?
                    .into_owned(),
            )
        })
    }

    fn mutate(&self, req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::mutate(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn lookup_remote(&self, req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::lookup_remote(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }

    fn list_records(&self, req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
        Box::pin(async move {
            Ok(ManagementServiceClient::list(self, req)
                .await
                .map_err(redact_connect_err)?
                .into_owned())
        })
    }
}

/// Resolve the authoritative executor `node_id` from the connected `ManagementBackend`
/// via `get_status_digest`, `get_subscription_capabilities`, and `list_provider_groups`,
/// falling back to `fallback_node_id` only if unavailable (Wave 3B P1 #7).
pub async fn resolve_authoritative_node_id<B: ManagementBackend>(
    backend: &B,
    workspace_id: &str,
    fallback_node_id: &str,
) -> String {
    if let Ok(digest) = backend
        .get_status_digest(StatusDigestRequest {
            active: true,
            limit: 32,
            workspace_id: (!workspace_id.is_empty()).then(|| workspace_id.to_owned()),
            ..Default::default()
        })
        .await
        && let Some(node_id) = digest.subscriptions.into_iter().find_map(|sub| {
            sub.execution_node_id
                .map(|id| id.trim().to_owned())
                .filter(|id| !id.is_empty())
        })
    {
        return node_id;
    }
    if let Ok(caps) = backend
        .get_subscription_capabilities(SubscriptionCapabilitiesRequest {
            workspace_id: workspace_id.to_owned(),
            ..Default::default()
        })
        .await
    {
        let nid = caps.node_id.trim();
        if !nid.is_empty() {
            return nid.to_owned();
        }
    }
    if let Ok(groups) = backend
        .list_provider_groups(ListSubscriptionProviderGroupsRequest {
            workspace_id: workspace_id.to_owned(),
            ..Default::default()
        })
        .await
    {
        let nid = groups.node_id.trim();
        if !nid.is_empty() {
            return nid.to_owned();
        }
    }
    fallback_node_id.to_owned()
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
        discovery_quarantined_skips: quarantined_from_skip_counts(&run.skip_counts),
        diagnostic_label: run.diagnostic_label.clone(),
    }
}

fn wire_subscription_entry_to_row(
    entry: SubscriptionEntry,
) -> Result<SubscriptionRowState, UiError> {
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
        draft_dirty: false,
        draft_base_revision: None,
        draft_conflict: false,
        server_revision: Some(entry.revision),
        next_check_at_ms,
        next_run_at_ms: next_check_at_ms,
        blocked_reason,
        effective_route,
        active_run_command_id: entry.active_run_command_id.or(runtime_active),
        active_route_choice: entry
            .active_route_choice
            .as_option()
            .map(route_choice_from_wire),
        live_progress: None,
        run_now: None,
        can_withdraw_pending: false,
        can_cancel_active_job: false,
        observation_key: None,
        last_settled_run,
        settled_quarantine_count: entry.settled_quarantine_count.unwrap_or(0),
        settlement_reconciliation_pending_run_id: None,
        settlement_reconciliation_lagging: false,
        run_history: Vec::new(),
    })
}

fn quarantined_from_skip_counts(skips: &[api::DiscoverySkip]) -> u64 {
    skips
        .iter()
        .filter(|s| s.reason.and_then(|r| r.as_known()) == Some(api::SkipReason::Quarantined))
        .map(|s| s.count)
        .sum()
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
        "deferred" => {
            // Preserve server-returned original `pending_command_id` on duplicate RunNow clicks
            // while busy so withdraw and auto-wakeup stay bound to the authoritative wakeup (C02).
            let pending_request_id = receipt
                .pending_command_id
                .filter(|id| !id.trim().is_empty())
                .or_else(|| receipt.pending.then(|| receipt.command_id.clone()));
            let pending_wakeup = receipt.pending || pending_request_id.is_some();
            RunNowState::Deferred {
                request_id: receipt.command_id,
                reason: receipt.deferred_reason.unwrap_or(receipt.reason),
                blocking_run_id: receipt.blocking_run_command_id,
                earliest_at_ms: receipt.earliest_at_ms.or(receipt.deferred_until_ms),
                pending_wakeup,
                pending_request_id,
            }
        }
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
        is_expired: false,
        can_apply_pause_missing: false,
        incomplete_reason: preview.incomplete_reason,
        indeterminate_count: preview.indeterminate_count,
        warnings: preview.warnings,
        items,
        added_count: preview.added_count,
        existing_count: preview.existing_count,
        conflict_count: preview.conflict_count,
        may_pause_count: preview.may_pause_count,
        last_receipt: None,
    }
}

fn wire_paid_receipt_to_state(
    receipt: ApplyPaidSubscriptionSyncReceipt,
) -> PaidSyncApplyReceiptState {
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
        } else if matches!(
            state,
            ObservedJobState::Running | ObservedJobState::Draining
        ) {
            ObservationLifecycleStatus::Live
        } else {
            ObservationLifecycleStatus::InactiveUnobserved
        },
        state,
        phase: job.state.clone(),
        completed: job.bytes_done_total,
        total: (job.known_bytes > 0).then_some(job.known_bytes),
        total_kind: if job.files_without_size == 0
            && job.directories_pending == 0
            && job.known_bytes > 0
        {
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
        waiting_reason: match job.state.as_str() {
            // Plain `"pending"` NEVER infers `Queued`; only explicit `"queued"` marks `Queued`.
            "queued" => WaitingReason::Queued,
            "paused" => WaitingReason::Paused,
            _ => WaitingReason::None,
        },
        observation_stale: false,
        targets_known: job.targets,
        targets_done: job.published_files,
        targets_final: job.directories_pending == 0,
        last_sample_at_ms: 0,
        stage_meters: Vec::new(),
    };
    progress.clamp_display_percent();

    let display_name = job
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            if job.provider_id.is_empty() {
                job.command_id.clone()
            } else {
                format!("{} ({})", job.provider_id, job.command_id)
            }
        });
    let origin = job
        .origin
        .filter(|o| matches!(o.as_str(), "capture" | "subscription" | "source"));

    JobRowState {
        name: display_name,
        run_command_id: job.command_id,
        namespace: "trove".into(),
        workspace_id: job.workspace_id,
        node_id: node_id.to_owned(),
        provider_id: job.provider_id,
        origin,
        durable_revision: job.revision,
        progress,
        expanded: false,
        targets: BTreeMap::new(),
        next_target_cursor: None,
        has_more_targets: true,
        supports_pause: job.can_pause,
        supports_resume: job.can_resume,
        supports_cancel: !state.is_terminal(),
        supports_retry: job.can_retry && job.replaced_by_command_id.is_none(),
        server_can_pause: Some(job.can_pause),
        server_can_resume: Some(job.can_resume),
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

impl From<&JobProgress> for ObservationWatermark {
    fn from(frame: &JobProgress) -> Self {
        Self {
            attempt: u32::try_from(frame.attempt.unwrap_or(1)).unwrap_or(1),
            generation: frame.generation,
            sequence: frame.sequence,
            stage_instance: frame.stage_instance,
            observation_id: frame.observation_id.clone().unwrap_or_default(),
        }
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
            Some(DurableJobState::Running) => ObservedJobState::Running,
            Some(DurableJobState::Paused) => ObservedJobState::Paused,
            Some(DurableJobState::Completed) => ObservedJobState::Succeeded,
            Some(DurableJobState::Cancelled) => ObservedJobState::Cancelled,
            Some(DurableJobState::Failed) => ObservedJobState::Failed,
            _ => ObservedJobState::Unobserved,
        },
    };
    let mut progress = JobProgressView {
        watermark: ObservationWatermark::from(&frame),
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
        stage_meters: frame
            .stage_meters
            .into_iter()
            .map(wire_stage_meter)
            .collect(),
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
                awaiting_durable_reconcile: false,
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
        awaiting_durable_reconcile: false,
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
    let summary = results.summary.as_option().map(wire_job_results_summary);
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

/// Wall-clock sampler injected from the authorized runtime boundary.
/// Samples enter state rules as recorded data, including a failed clock read (`None`).
pub type ClockFn = Arc<dyn Fn() -> Option<u64> + Send + Sync>;

// --- Standalone executors ---

pub async fn execute_subscription_work<B: ManagementBackend>(
    backend: &B,
    clock: &ClockFn,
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
                    node_id: (!resp.node_id.trim().is_empty()).then_some(resp.node_id),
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
            let expected_ws = workspace_id.clone();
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
                        if let Some(key) = entry.key.as_option()
                            && !key.workspace_id.is_empty()
                            && !expected_ws.is_empty()
                            && key.workspace_id != expected_ws
                        {
                            continue;
                        }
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
                    sampled_unix_ms: clock(),
                    preview: Box::new(wire_paid_preview_to_state(preview)),
                },
                Err(err) => SubscriptionOpsReply::Failed {
                    provider_id: Some(provider_id),
                    error: UiError::from(err),
                },
            }
        }
        SubscriptionOpsWork::ApplyPaidSync {
            expires_at_ms,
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
            let sampled_unix_ms = clock();
            if sampled_unix_ms.is_none_or(|now| now >= expires_at_ms) {
                return SubscriptionOpsReply::PaidSyncExpiredBeforeSend {
                    command_id,
                    preview_id,
                    expires_at_ms,
                    rule_version,
                    sampled_unix_ms,
                };
            }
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
                            // `SubscriptionRun` carries discovery skip counts, NOT per-run
                            // projection quarantine rows; keep the two metrics strictly distinct.
                            projection_quarantined: 0,
                            discovery_quarantined_skips: quarantined_from_skip_counts(
                                &r.skip_counts,
                            ),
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
        SubscriptionOpsWork::RefreshSubscriptionStats {
            workspace_id,
            provider_id,
            subscription_id,
            attempt,
            ..
        } => {
            if attempt > 0 {
                let backoff_ms = 25u64.saturating_mul(u64::from(attempt.min(4)));
                rust_runtime::sleep(Duration::from_millis(backoff_ms)).await;
            }
            // Find the updated subscription entry in its provider group WITH `include_summary: true`
            // so server-authoritative `last_settled_run`, `projection_quarantined`,
            // `settled_quarantine_count`, and next run schedule update cleanly without clobbering
            // Plane 1 dirty drafts (C01/F04).
            let mut matched_row: Option<SubscriptionRowState> = None;
            let mut last_run_quarantine: Option<(String, u64)> = None;
            let mut after = String::new();
            for _ in 0..32 {
                match backend
                    .list_subscriptions(ListSubscriptionsRequest {
                        workspace_id: workspace_id.clone(),
                        provider: Some(provider_id.clone()),
                        after: after.clone(),
                        limit: 128,
                        include_summary: true,
                        ..Default::default()
                    })
                    .await
                {
                    Ok(resp) => {
                        for entry in resp.entries {
                            let id = entry
                                .key
                                .as_option()
                                .map(|k| k.item_id.as_str())
                                .unwrap_or_default();
                            if id == subscription_id {
                                if let Some(lr) = entry.last_run.as_option() {
                                    last_run_quarantine =
                                        Some((lr.command_id.clone(), lr.projection_quarantined));
                                }
                                if let Ok(row) = wire_subscription_entry_to_row(entry) {
                                    matched_row = Some(row);
                                }
                                break;
                            }
                        }
                        if matched_row.is_some() || resp.next.is_empty() {
                            break;
                        }
                        after = resp.next;
                    }
                    Err(err) => {
                        return SubscriptionOpsReply::Failed {
                            provider_id: Some(provider_id),
                            error: UiError::from(err),
                        };
                    }
                }
            }

            let settled_run_quarantine: Option<(String, u64)> = matched_row
                .as_ref()
                .and_then(|row| row.last_settled_run.as_ref())
                .map(|r| (r.command_id.clone(), r.projection_quarantined));

            let run_history: Vec<SettledRunSummary> = match backend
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
                Ok(hist) => hist
                    .runs
                    .into_iter()
                    .map(|r| {
                        let discovery_quarantined_skips =
                            quarantined_from_skip_counts(&r.skip_counts);
                        // Preserve exact per-run `projection_quarantined` strictly from
                        // authoritative summary records (NEVER conflate with discovery skips!).
                        let projection_quarantined = if let Some((ref cmd, q)) =
                            settled_run_quarantine
                            && *cmd == r.command_id
                        {
                            q
                        } else if let Some((ref cmd, q)) = last_run_quarantine
                            && *cmd == r.command_id
                        {
                            q
                        } else {
                            0
                        };
                        SettledRunSummary {
                            command_id: r.command_id,
                            started_at_ms: r.started_at_ms,
                            finished_at_ms: r.finished_at_ms,
                            state: r.state,
                            published: r.published,
                            failed: r.failed,
                            skipped: r.skipped,
                            projection_quarantined,
                            discovery_quarantined_skips,
                            diagnostic_label: r.diagnostic_label,
                        }
                    })
                    .collect(),
                Err(_) => Vec::new(),
            };

            let (
                revision,
                draft,
                next_check_at_ms,
                blocked_reason,
                last_settled_run,
                settled_quarantine_count,
                active_run_command_id,
            ) = match matched_row {
                Some(row) => (
                    Some(row.revision),
                    Some(Box::new(row.draft)),
                    row.next_check_at_ms,
                    row.blocked_reason,
                    // Authoritative `summary.last_settled_run` ONLY — never substitute
                    // `run_history` or conflate `settled_quarantine_count` with per-run counts!
                    row.last_settled_run,
                    row.settled_quarantine_count,
                    row.active_run_command_id,
                ),
                None => (None, None, None, None, None, 0, None),
            };

            SubscriptionOpsReply::SubscriptionStatsRefreshed {
                subscription_id,
                revision,
                draft,
                next_check_at_ms,
                blocked_reason,
                last_settled_run,
                settled_quarantine_count,
                run_history,
                active_run_command_id,
            }
        }
    }
}

pub async fn execute_route_work<B: ManagementBackend>(
    backend: &B,
    work: RouteOpsWork,
) -> RouteOpsReply {
    match work {
        RouteOpsWork::ListRoutes { workspace_id, .. } => match backend.list_routes().await {
            Ok(list) => {
                let provider_overrides = if !workspace_id.is_empty() {
                    match backend
                        .list_records(Page {
                            kind: "subscription-provider-route".into(),
                            workspace_id: workspace_id.clone(),
                            limit: 128,
                            ..Default::default()
                        })
                        .await
                    {
                        Ok(records) => {
                            let mut map = BTreeMap::new();
                            for rec in records.records {
                                if let Some(record::Value::SubscriptionProviderRoute(v)) = rec.value
                                    && !v.inherit
                                    && let Some(choice) = v.route.as_option()
                                {
                                    let parsed = route_choice_from_wire(choice);
                                    if parsed != RouteChoiceValue::Inherit {
                                        map.insert(v.provider, parsed);
                                    }
                                }
                            }
                            Some(map)
                        }
                        Err(_) => None,
                    }
                } else {
                    None
                };
                let frozen_active_routes = if !workspace_id.is_empty() {
                    match backend
                        .list_subscriptions(ListSubscriptionsRequest {
                            workspace_id,
                            limit: 128,
                            include_summary: true,
                            ..Default::default()
                        })
                        .await
                    {
                        Ok(resp) => {
                            let mut map = BTreeMap::new();
                            for entry in resp.entries {
                                let active_cmd = entry.active_run_command_id.or_else(|| {
                                    entry
                                        .runtime
                                        .as_option()
                                        .and_then(|rt| rt.active_command_id.clone())
                                });
                                if let (Some(run_id), Some(choice)) =
                                    (active_cmd, entry.active_route_choice.as_option())
                                {
                                    map.insert(run_id, route_choice_from_wire(choice));
                                }
                            }
                            Some(map)
                        }
                        Err(_) => None,
                    }
                } else {
                    None
                };
                RouteOpsReply::RoutesLoaded {
                    catalog: wire_route_list_to_catalog(list),
                    provider_overrides,
                    frozen_active_routes,
                }
            }
            Err(err) => RouteOpsReply::Failed {
                subscription_id: None,
                error: UiError::from(err),
            },
        },
        RouteOpsWork::PersistProviderRouteOverride {
            workspace_id,
            provider_id,
            route,
            ..
        } => {
            if provider_id.trim().is_empty() {
                return RouteOpsReply::Failed {
                    subscription_id: None,
                    error: UiError::invalid_argument(
                        "provider_id is required to persist provider route override",
                    ),
                };
            }
            if workspace_id.trim().is_empty() {
                return RouteOpsReply::Failed {
                    subscription_id: None,
                    error: UiError::invalid_argument(
                        "workspace_id is required to persist provider route override",
                    ),
                };
            }
            let (record_id, expected_revision) = match backend
                .lookup_remote(RemoteKey {
                    kind: "subscription-provider-route".into(),
                    provider: provider_id.clone(),
                    workspace_id: workspace_id.clone(),
                    remote_id: provider_id.clone(),
                    ..Default::default()
                })
                .await
            {
                Ok(existing) => {
                    let id = match existing.value {
                        Some(record::Value::SubscriptionProviderRoute(v)) if !v.id.is_empty() => {
                            v.id
                        }
                        _ => uuid::Uuid::now_v7().to_string(),
                    };
                    (id, existing.revision)
                }
                Err(err) if err.code == ErrorCode::NotFound => {
                    (uuid::Uuid::now_v7().to_string(), 0)
                }
                Err(err) => {
                    return RouteOpsReply::Failed {
                        subscription_id: None,
                        error: UiError::from(err),
                    };
                }
            };
            let effective_route = route.filter(|r| *r != RouteChoiceValue::Inherit);
            let inherit = effective_route.is_none();
            let mutation = Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                expected_revision,
                record: Some(Record {
                    revision: expected_revision,
                    value: Some(record::Value::SubscriptionProviderRoute(
                        SubscriptionProviderRoute {
                            id: record_id,
                            workspace_id,
                            provider: provider_id.clone(),
                            inherit,
                            route: effective_route
                                .as_ref()
                                .and_then(route_choice_to_wire)
                                .into(),
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            };
            match backend.mutate(mutation).await {
                Ok(receipt) => {
                    let confirmed_route = receipt
                        .record
                        .as_option()
                        .and_then(|rec| match rec.value.as_ref() {
                            Some(record::Value::SubscriptionProviderRoute(v)) => {
                                if v.inherit {
                                    Some(None)
                                } else {
                                    Some(v.route.as_option().map(route_choice_from_wire))
                                }
                            }
                            _ => None,
                        })
                        .unwrap_or(effective_route);
                    RouteOpsReply::ProviderRouteOverridePersisted {
                        provider_id,
                        route: confirmed_route,
                    }
                }
                Err(err) => RouteOpsReply::Failed {
                    subscription_id: None,
                    error: UiError::from_write_error(err),
                },
            }
        }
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
                Ok(()) => RouteOpsReply::FeedRefreshed { subscription_id },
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

/// The actor owns this future. Dropping the last observer cancels the request
/// and drops the stream even if opening it is still blocked on the network.
async fn forward_watch(
    backend: &impl ManagementBackend,
    engine: &Inbox<ActivitySession>,
    key: &JobObservationKey,
    watch_generation: u64,
) {
    use futures::StreamExt;

    let result = backend.watch_activity_progress(key.clone()).await;
    let mut final_status = None;
    if let Ok(mut stream) = result {
        loop {
            match stream.next().await {
                Some(Ok(frame)) => {
                    if frame.command_id != key.run_command_id
                        || (!frame.namespace.is_empty() && frame.namespace != key.namespace)
                    {
                        continue;
                    }
                    let (status, progress, targets) = wire_job_progress_to_view(frame);
                    final_status = match status {
                        ObservationLifecycleStatus::Completed => Some(status),
                        ObservationLifecycleStatus::InactiveUnobserved
                            if !progress.state.is_active()
                                && progress.state != ObservedJobState::Unobserved =>
                        {
                            Some(status)
                        }
                        _ => None,
                    };
                    if engine
                        .dispatch(ActivityIntent::ReceiveProgressFrame {
                            watch_generation,
                            key: key.clone(),
                            progress: Box::new(progress),
                            active_targets: targets,
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                None => break,
                Some(Err(_)) => {
                    final_status = None;
                    break;
                }
            }
        }
    }
    let end = match final_status {
        Some(status) => ActivityIntent::StreamCompleted {
            key: key.clone(),
            watch_generation,
            status,
        },
        None => ActivityIntent::StreamDisconnected {
            key: key.clone(),
            watch_generation,
        },
    };
    let _ = engine.dispatch(end).await;
}

/// Execute one `ActivityWork` against a native `ManagementBackend` (and optional local
/// `Library` for file visibility resolution), forwarding live progress watches into
/// `activity_inbox` when provided.
pub async fn execute_activity_work<B: ManagementBackend>(
    backend: &B,
    library: Option<&Arc<Library>>,
    activity_inbox: Option<&Inbox<ActivitySession>>,
    work: ActivityWork,
) -> ActivityReply {
    match work {
        ActivityWork::ListJobs {
            node_id: nid,
            workspace_id,
            status_filter,
            provider_filter,
            origin_filter,
            after,
            limit,
        } => {
            let append = !after.is_empty();
            let expected_ws = workspace_id.clone();
            match backend
                .list_jobs(JobPage {
                    after,
                    limit,
                    state: status_filter,
                    provider_id: provider_filter,
                    workspace_id: Some(workspace_id),
                    newest_first: true,
                    origin: origin_filter,
                    ..Default::default()
                })
                .await
            {
                Ok(resp) => ActivityReply::JobsLoaded {
                    jobs: resp
                        .jobs
                        .into_iter()
                        .filter(|j| {
                            expected_ws.is_empty()
                                || j.workspace_id.is_empty()
                                || j.workspace_id == expected_ws
                        })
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
        ActivityWork::StartWatchJobProgress {
            key,
            watch_generation,
        } => {
            if let Some(inbox) = activity_inbox {
                forward_watch(backend, inbox, &key, watch_generation).await;
            }
            ActivityReply::WatchAcknowledged { key }
        }
        ActivityWork::StopWatchJobProgress { key, .. } => ActivityReply::WatchAcknowledged { key },
        ActivityWork::ReadDurableJobState { key } => match backend
            .get_job(JobKey {
                command_id: key.run_command_id.clone(),
                workspace_id: Some(key.workspace_id.clone()),
                ..Default::default()
            })
            .await
        {
            Ok(job) => {
                if !key.workspace_id.is_empty()
                    && !job.workspace_id.is_empty()
                    && job.workspace_id != key.workspace_id
                {
                    return ActivityReply::Failed {
                        error: UiError::permission_denied("management permission denied"),
                    };
                }
                ActivityReply::DurableJobLoaded {
                    job: Box::new(wire_job_to_row(&key.node_id, job)),
                    key,
                }
            }
            Err(err) => ActivityReply::Failed {
                error: UiError::from(err),
            },
        },
        ActivityWork::ListJobTargets {
            workspace_id,
            run_command_id,
            after_target_key,
            limit,
        } => {
            let append = !after_target_key.is_empty();
            match backend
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
            node_id: nid,
            workspace_id,
            run_command_id,
        } => {
            let expected_ws = workspace_id.clone();
            match backend
                .pause_job(JobKey {
                    command_id: run_command_id,
                    workspace_id: Some(workspace_id),
                    ..Default::default()
                })
                .await
            {
                Ok(job) => {
                    if !expected_ws.is_empty()
                        && !job.workspace_id.is_empty()
                        && job.workspace_id != expected_ws
                    {
                        return ActivityReply::Failed {
                            error: UiError::permission_denied("management permission denied"),
                        };
                    }
                    ActivityReply::JobControlApplied {
                        job: Box::new(wire_job_to_row(&nid, job)),
                    }
                }
                Err(err) => ActivityReply::Failed {
                    error: UiError::from(err),
                },
            }
        }
        ActivityWork::ResumeJob {
            node_id: nid,
            workspace_id,
            run_command_id,
        } => {
            let expected_ws = workspace_id.clone();
            match backend
                .resume_job(JobKey {
                    command_id: run_command_id,
                    workspace_id: Some(workspace_id),
                    ..Default::default()
                })
                .await
            {
                Ok(job) => {
                    if !expected_ws.is_empty()
                        && !job.workspace_id.is_empty()
                        && job.workspace_id != expected_ws
                    {
                        return ActivityReply::Failed {
                            error: UiError::permission_denied("management permission denied"),
                        };
                    }
                    ActivityReply::JobControlApplied {
                        job: Box::new(wire_job_to_row(&nid, job)),
                    }
                }
                Err(err) => ActivityReply::Failed {
                    error: UiError::from(err),
                },
            }
        }
        ActivityWork::CancelJob {
            node_id: nid,
            workspace_id,
            run_command_id,
        } => {
            let expected_ws = workspace_id.clone();
            match backend
                .cancel_job(JobKey {
                    command_id: run_command_id,
                    workspace_id: Some(workspace_id),
                    ..Default::default()
                })
                .await
            {
                Ok(job) => {
                    if !expected_ws.is_empty()
                        && !job.workspace_id.is_empty()
                        && job.workspace_id != expected_ws
                    {
                        return ActivityReply::Failed {
                            error: UiError::permission_denied("management permission denied"),
                        };
                    }
                    ActivityReply::JobControlApplied {
                        job: Box::new(wire_job_to_row(&nid, job)),
                    }
                }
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
        } => match backend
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
                let (coverage, entries, summary, next_cursor) = wire_job_results_to_entries(resp);
                let local_visible_files = if let Some(library) = library {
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
        },
        ActivityWork::CheckLocalFileVisibility {
            run_command_id,
            file_ids,
            ..
        } => {
            let mut visible_file_to_works: BTreeMap<String, Vec<String>> = BTreeMap::new();
            if let Some(library) = library {
                for fid in file_ids {
                    let hit = SearchHit {
                        item_id: fid.clone(),
                        kind: SearchKind::File,
                        title: String::new(),
                        field: SearchField::FileName,
                        matched_as: SearchMatch::Exact,
                        snippet: String::new(),
                    };
                    if let Ok(ResolvedSearchHit::File { work_bindings, .. }) = library
                        .catalog()
                        .resolve_search_hit_checked(&hit, &ItemQueryScope::All, None, None)
                        .await
                    {
                        let work_ids = work_bindings.into_iter().map(|b| b.work_id).collect();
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

/// Spawn the shared native management background tasks (authoritative `node_id` resolution,
/// `Activity <-> SubscriptionOps/RouteOps` live progress bridging, observation staleness ticks,
/// and paid-sync preview deadline clock) bounded by `cancel`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_backend_background_tasks<B: ManagementBackend>(
    active_node_id: Arc<Mutex<String>>,
    workspace_id: String,
    backend: Arc<B>,
    clock: ClockFn,
    subscriptions: &Arc<Engine<SubscriptionOps>>,
    routes: &Arc<Engine<RouteOps>>,
    activity: &Arc<Engine<ActivitySession>>,
    driver_cancel: CancellationToken,
) -> Vec<TaskHandle<()>> {
    let initial_node_id = active_node_id
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let mut background_tasks = Vec::new();

    // 1. Resolve authoritative executor `node_id` from connected ManagementBackend and
    //    propagate across SubscriptionOps, RouteOps, and ActivitySession (Wave 3B P1 #7).
    {
        let cancel = driver_cancel.clone();
        let b = backend.clone();
        let ws = workspace_id;
        let initial_nid = initial_node_id;
        let nid_slot = active_node_id.clone();
        let subs = subscriptions.inbox();
        let rts = routes.inbox();
        let act = activity.inbox();
        background_tasks.push(rust_runtime::spawn(async move {
            let resolved = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                nid = resolve_authoritative_node_id(&*b, &ws, &initial_nid) => nid,
            };
            if resolved.trim().is_empty() || resolved == initial_nid {
                return;
            }
            *nid_slot.lock().unwrap_or_else(|e| e.into_inner()) = resolved.clone();
            let _ = subs
                .dispatch(SubscriptionOpsIntent::SetNodeId {
                    node_id: resolved.clone(),
                })
                .await;
            let _ = rts
                .dispatch(RouteOpsIntent::SetNodeId {
                    node_id: resolved.clone(),
                })
                .await;
            let _ = act
                .dispatch(ActivityIntent::SetNodeId { node_id: resolved })
                .await;
        }));
    }

    // 2. Bridge live progress & terminal settlement from ActivitySession -> SubscriptionOps
    //    & RouteOps, and mirror active subscription frozen routes -> RouteOps (Wave 3B P1 #13/#14).
    {
        let cancel = driver_cancel.clone();
        let nid_slot = active_node_id;
        let subs = subscriptions.inbox();
        let rts = routes.inbox();
        let act = activity.inbox();
        let mut sub_stream = subscriptions.updates();
        let mut act_stream = activity.updates();
        background_tasks.push(rust_runtime::spawn(async move {
            use futures::StreamExt;
            let mut run_to_sub: BTreeMap<String, String> = BTreeMap::new();
            let mut sub_to_active_run: BTreeMap<String, String> = BTreeMap::new();
            let mut last_forwarded: BTreeMap<
                (String, String),
                (Option<SubscriptionLiveProgress>, bool),
            > = BTreeMap::new();
            let mut last_frozen_routes: BTreeMap<String, RouteChoiceValue> = BTreeMap::new();
            let mut latest_jobs: BTreeMap<String, JobRowState> = BTreeMap::new();
            let mut projection = super::RowProjection::default();
            let mut node_generation = 0u64;
            let mut last_propagated_node_id = nid_slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();

            let forward_for_job = |job: &JobRowState,
                                   run_to_sub: &BTreeMap<String, String>,
                                   sub_to_active_run: &BTreeMap<String, String>,
                                   last_forwarded: &mut BTreeMap<
                (String, String),
                (Option<SubscriptionLiveProgress>, bool),
            >|
             -> Option<(
                SubscriptionOpsIntent,
                Option<(String, String)>,
            )> {
                let sub_id = run_to_sub.get(&job.run_command_id)?;
                // Ignore late events for runs that have been superseded by a newer run!
                if sub_to_active_run.get(sub_id) != Some(&job.run_command_id) {
                    return None;
                }
                let (progress, settled, release_run) = if job.progress.state.is_terminal() {
                    (
                        None,
                        true,
                        Some((sub_id.clone(), job.run_command_id.clone())),
                    )
                } else if job.progress.state.is_active() || job.progress.observation_stale {
                    (
                        Some(SubscriptionLiveProgress {
                            run_command_id: job.run_command_id.clone(),
                            phase: job.progress.phase.clone(),
                            percent: job.progress.display_percent,
                            rate_per_sec: job.progress.rate_per_sec,
                            eta_seconds: job.progress.eta_seconds,
                            stale: job.progress.observation_stale,
                        }),
                        false,
                        None,
                    )
                } else {
                    return None;
                };
                let dedup_key = (sub_id.clone(), job.run_command_id.clone());
                let val = (progress.clone(), settled);
                if last_forwarded.get(&dedup_key) == Some(&val) {
                    return None;
                }
                last_forwarded.insert(dedup_key, val);
                Some((
                    SubscriptionOpsIntent::SyncLiveProgress {
                        subscription_id: sub_id.clone(),
                        run_command_id: Some(job.run_command_id.clone()),
                        progress,
                        settled,
                    },
                    release_run,
                ))
            };

            loop {
                let changed_runs = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    sub_item = sub_stream.next() => {
                        let Some(Ok(snap)) = sub_item else {
                            break;
                        };
                        if !snap.view.node_id.trim().is_empty()
                            && snap.view.node_id != last_propagated_node_id
                        {
                            node_generation = node_generation.saturating_add(1);
                            latest_jobs.clear();
                            last_forwarded.clear();
                            run_to_sub.clear();
                            sub_to_active_run.clear();
                            last_frozen_routes.clear();
                            last_propagated_node_id = snap.view.node_id.clone();
                            *nid_slot.lock().unwrap_or_else(|e| e.into_inner()) =
                                last_propagated_node_id.clone();
                            let _ = rts
                                .dispatch(RouteOpsIntent::SetNodeId {
                                    node_id: last_propagated_node_id.clone(),
                                })
                                .await;
                            let _ = act
                                .dispatch(ActivityIntent::SetNodeId {
                                    node_id: last_propagated_node_id.clone(),
                                })
                                .await;
                        }
                        let mut active_routes: BTreeMap<String, RouteChoiceValue> =
                            BTreeMap::new();
                        let mut newly_linked_runs = Vec::new();
                        for group in &snap.view.groups {
                            for row in &group.entries {
                                let active_cmd = row
                                    .active_run_command_id
                                    .as_deref()
                                    .or_else(|| {
                                        row.run_now
                                            .as_ref()
                                            .and_then(RunNowState::run_command_id)
                                    });
                                if let Some(run_id) = active_cmd {
                                    if let Some(prev_run_id) = sub_to_active_run.insert(
                                        row.subscription_id.clone(),
                                        run_id.to_owned(),
                                    ) && prev_run_id != run_id
                                    {
                                        run_to_sub.remove(&prev_run_id);
                                        last_forwarded.remove(&(
                                            row.subscription_id.clone(),
                                            prev_run_id,
                                        ));
                                    }
                                    if run_to_sub.insert(
                                        run_id.to_owned(),
                                        row.subscription_id.clone(),
                                    ).is_none() {
                                        newly_linked_runs.push(run_id.to_owned());
                                    }
                                    if let Some(choice) = &row.active_route_choice {
                                        active_routes
                                            .insert(run_id.to_owned(), choice.clone());
                                    }
                                } else if let Some(prev_run_id) =
                                    sub_to_active_run.remove(&row.subscription_id)
                                {
                                    run_to_sub.remove(&prev_run_id);
                                    last_forwarded.remove(&(
                                        row.subscription_id.clone(),
                                        prev_run_id,
                                    ));
                                }
                            }
                        }
                        let mut delta_routes = BTreeMap::new();
                        for (run_id, choice) in active_routes {
                            if last_frozen_routes.get(&run_id) != Some(&choice) {
                                last_frozen_routes.insert(run_id.clone(), choice.clone());
                                delta_routes.insert(run_id, choice);
                            }
                        }
                        if !delta_routes.is_empty() {
                            let _ = rts
                                .dispatch(RouteOpsIntent::SyncFrozenActiveRoutes {
                                    active_routes: delta_routes,
                                })
                                .await;
                        }
                        newly_linked_runs
                    }
                    act_item = act_stream.next() => {
                        let Some(Ok(snap)) = act_item else { break; };
                        if snap.view.node_id != last_propagated_node_id { continue; }
                        let Ok(Some(update)) = projection.update(node_generation, snap.revision,
                            &snap.view.jobs, |job| job.run_command_id.clone()) else { continue; };
                        let jobs = match update {
                            ListUpdate::Reset { rows, .. } => {
                                latest_jobs.clear();
                                rows
                            }
                            ListUpdate::Patch(delta) => delta.changes.into_iter().filter_map(|change| match change {
                                Change::Insert {value,..} | Change::Replace {value,..} => Some(value),
                                Change::Remove(key) => { latest_jobs.remove(&key); None }
                                Change::Move {..} => None,
                            }).collect(),
                        };
                        jobs.into_iter().map(|job| {
                            let id = job.run_command_id.clone();
                            latest_jobs.insert(id.clone(), job);
                            id
                        }).collect::<Vec<_>>()
                    }
                };
                for run_id in changed_runs {
                    let Some(job) = latest_jobs.get(&run_id) else {
                        continue;
                    };
                    let Some((intent, release_run)) = forward_for_job(
                        job,
                        &run_to_sub,
                        &sub_to_active_run,
                        &mut last_forwarded,
                    ) else {
                        continue;
                    };
                    if subs.dispatch(intent).await.is_err() {
                        return;
                    }
                    if let Some((rel_sub, rel_run)) = release_run {
                        run_to_sub.remove(&rel_run);
                        if sub_to_active_run.get(&rel_sub) == Some(&rel_run) {
                            sub_to_active_run.remove(&rel_sub);
                        }
                        last_frozen_routes.remove(&rel_run);
                        let _ = rts
                            .dispatch(RouteOpsIntent::ReleaseRunRoute {
                                run_command_id: rel_run,
                            })
                            .await;
                    }
                }
            }
        }));
    }

    // 3. Observation staleness ticks scoped to live observation subscriptions.
    {
        let cancel = driver_cancel.clone();
        let act = activity.inbox();
        let mut snapshots = activity.updates();
        background_tasks.push(rust_runtime::spawn(async move {
            use futures::StreamExt;
            let mut live = false;
            let mut tick = Box::pin(rust_runtime::sleep(Duration::from_millis(250)));
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = &mut tick, if live => {
                        if act.dispatch(ActivityIntent::TickStaleness).await.is_err() { break; }
                        tick = Box::pin(rust_runtime::sleep(Duration::from_millis(250)));
                    }
                    frame = snapshots.next() => {
                        let Some(Ok(frame)) = frame else { break; };
                        live = !frame.view.active_observation_counts.is_empty();
                    }
                }
            }
        }));
    }

    // 4. Paid-sync preview expiration timer.
    {
        let cancel = driver_cancel;
        let inbox = subscriptions.inbox();
        let mut snapshots = subscriptions.updates();
        let timer_clock = clock;
        background_tasks.push(rust_runtime::spawn(async move {
            use futures::StreamExt;
            let mut deadline: Option<(String, u64)> = None;
            loop {
                let wait = deadline.as_ref().map_or(0, |(_, end)| {
                    end.saturating_sub(timer_clock().unwrap_or(u64::MAX))
                        .min(60_000)
                });
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = rust_runtime::sleep(Duration::from_millis(wait)), if deadline.is_some() => {
                        let sample = timer_clock();
                        let Some((preview_id,expires_at_ms)) = deadline.as_ref() else {continue;};
                        if sample.is_some_and(|now| now < *expires_at_ms) {continue;}
                        if inbox.dispatch(SubscriptionOpsIntent::PreviewClock {
                            preview_id: preview_id.clone(), expires_at_ms: *expires_at_ms, sampled_unix_ms: sample,
                        }).await.is_err() {break;}
                        deadline = None;
                    }
                    frame = snapshots.next() => {
                        let Some(Ok(frame)) = frame else { break; };
                        deadline = frame.view.paid_sync_preview
                            .filter(|p| !p.is_expired)
                            .map(|p| (p.preview_id, p.expires_at_ms));
                    }
                }
            }
        }));
    }

    background_tasks
}

/// Live driver coordinating `SubscriptionOps`, `RouteOps`, and `ActivitySession` against
/// any `ManagementBackend` (local direct `Arc<Management>` or Connect IPC/HTTPS client).
pub struct ManagementOpsDriver<B: ManagementBackend> {
    backend: Arc<B>,
    library: Option<Arc<Library>>,
    clock: ClockFn,
    subscriptions: Arc<Engine<SubscriptionOps>>,
    routes: Arc<Engine<RouteOps>>,
    activity: Arc<Engine<ActivitySession>>,
    driver_cancel: CancellationToken,
    background_tasks: Mutex<Vec<TaskHandle<()>>>,
    closing: OnceLock<rust_runtime::SharedTask<Result<(), ActorError>>>,
}

impl<B: ManagementBackend> ManagementOpsDriver<B> {
    pub fn start(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        backend: Arc<B>,
        library: Option<Arc<Library>>,
        clock: ClockFn,
    ) -> Result<Self, ActorError> {
        let node_id = node_id.into();
        let workspace_id = workspace_id.into();
        let active_node_id = Arc::new(Mutex::new(node_id.clone()));

        let sub_backend = backend.clone();
        let sub_clock = clock.clone();
        let subscriptions = Arc::new(Engine::start(
            SubscriptionOps::new(node_id.clone(), workspace_id.clone()),
            move |work| {
                let b = sub_backend.clone();
                let c = sub_clock.clone();
                async move { execute_subscription_work(&*b, &c, work).await }
            },
        )?);

        let route_backend = backend.clone();
        let routes = Arc::new(Engine::start(
            RouteOps::for_workspace(node_id.clone(), workspace_id.clone()),
            move |work| {
                let b = route_backend.clone();
                async move { execute_route_work(&*b, work).await }
            },
        )?);

        let act_backend = backend.clone();
        let act_library = library.clone();
        let activity_slot = Arc::new(OnceLock::<Inbox<ActivitySession>>::new());
        let activity_slot_driver = activity_slot.clone();

        let activity = Arc::new(Engine::start(
            ActivitySession::new(node_id.clone(), workspace_id.clone()),
            move |work| {
                let b = act_backend.clone();
                let lib = act_library.clone();
                let eng_slot = activity_slot_driver.clone();
                async move { execute_activity_work(&*b, lib.as_ref(), eng_slot.get(), work).await }
            },
        )?);
        let _ = activity_slot.set(activity.inbox());

        let driver_cancel = CancellationToken::new();
        let background_tasks = spawn_backend_background_tasks(
            active_node_id,
            workspace_id,
            backend.clone(),
            clock.clone(),
            &subscriptions,
            &routes,
            &activity,
            driver_cancel.clone(),
        );

        Ok(Self {
            backend,
            library,
            clock,
            subscriptions,
            routes,
            activity,
            driver_cancel,
            background_tasks: Mutex::new(background_tasks),
            closing: OnceLock::new(),
        })
    }

    pub fn set_metrics_enabled(&self, enabled: bool) {
        self.subscriptions.enable_metrics(enabled);
        self.routes.enable_metrics(enabled);
        self.activity.enable_metrics(enabled);
    }

    pub fn drain_subscription_diagnostics(
        &self,
    ) -> (
        rust_state::Batch<crate::SubscriptionOpsMetric>,
        rust_state::RuntimeCounters,
    ) {
        self.subscriptions.drain_diagnostics()
    }

    pub fn drain_route_diagnostics(
        &self,
    ) -> (
        rust_state::Batch<crate::RouteOpsMetric>,
        rust_state::RuntimeCounters,
    ) {
        self.routes.drain_diagnostics()
    }

    pub fn drain_activity_diagnostics(
        &self,
    ) -> (
        rust_state::Batch<crate::ActivityMetric>,
        rust_state::RuntimeCounters,
    ) {
        self.activity.drain_diagnostics()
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
    ) -> Result<rust_state::Decision<crate::SubscriptionOpsFact>, ActorError> {
        let mut intent = intent;
        match &mut intent {
            SubscriptionOpsIntent::PreviewClock {
                sampled_unix_ms, ..
            }
            | SubscriptionOpsIntent::ConfirmApplyPaidSync {
                sampled_unix_ms, ..
            } => *sampled_unix_ms = (self.clock)(),
            _ => {}
        }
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

    pub async fn dispatch_route(
        &self,
        intent: RouteOpsIntent,
    ) -> Result<rust_state::Decision<crate::RouteOpsFact>, ActorError> {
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

    pub async fn dispatch_activity(
        &self,
        intent: ActivityIntent,
    ) -> Result<rust_state::Decision<crate::ActivityFact>, ActorError> {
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
    pub async fn close(&self) -> Result<(), ActorError> {
        let task = self.closing.get_or_init(|| {
            self.driver_cancel.cancel();
            let bg = std::mem::take(&mut *self.background_tasks.lock().unwrap());
            let subs = self.subscriptions.clone();
            let routes = self.routes.clone();
            let activity = self.activity.clone();
            let finish_subs = subs.begin_close();
            let finish_routes = routes.begin_close();
            let finish_activity = activity.begin_close();
            rust_runtime::spawn(async move {
                for handle in bg {
                    handle.cancel();
                    let _ = handle.wait().await;
                }
                let a = subs.cleanup(SubscriptionOpsIntent::Close).await;
                let b = routes.cleanup(RouteOpsIntent::Close).await;
                let c = activity.cleanup(ActivityIntent::Close).await;
                let results = [
                    finish_subs.wait().await,
                    finish_routes.wait().await,
                    finish_activity.wait().await,
                ];
                for result in results {
                    result.outcome?;
                }
                a?;
                b?;
                c?;
                Ok(())
            })
            .shared()
        });
        let outcome = task.wait().await;
        outcome.cleanup.map_err(|_| ActorError::ExecutorStopped)?;
        outcome.business.map_err(|_| ActorError::ExecutorStopped)?
    }
}

impl<B: ManagementBackend> Drop for ManagementOpsDriver<B> {
    fn drop(&mut self) {
        self.driver_cancel.cancel();
        for task in self.background_tasks.get_mut().unwrap().drain(..) {
            task.cancel();
        }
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
        ) -> BoxFuture<
            '_,
            Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
        > {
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
                manual_only: false,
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

    fn test_clock() -> ClockFn {
        Arc::new(|| Some(1_735_000_000_000))
    }

    #[tokio::test]
    async fn already_expired_apply_stops_before_the_backend_call() {
        let backend = StubManagementBackend::new(None);
        let clock = test_clock();
        let reply = execute_subscription_work(
            &backend,
            &clock,
            SubscriptionOpsWork::ApplyPaidSync {
                command_id: "synthetic".into(),
                preview_id: "preview".into(),
                node_id: "node".into(),
                workspace_id: "workspace".into(),
                provider: "test".into(),
                account_id: "account".into(),
                batch_id: "batch".into(),
                rule_version: 1,
                pause_missing: false,
                expect_complete: true,
                expires_at_ms: 0,
            },
        )
        .await;
        assert!(
            matches!(reply, SubscriptionOpsReply::PaidSyncExpiredBeforeSend {
            command_id, preview_id, rule_version: 1, expires_at_ms: 0, ..
        } if command_id == "synthetic" && preview_id == "preview")
        );
    }

    #[tokio::test]
    async fn execute_subscription_work_returns_run_now_failed_on_error() {
        let mut backend = StubManagementBackend::new(None);
        backend.run_now_error = Some(ConnectError::failed_precondition("subscription disabled"));

        let clock = test_clock();
        let reply = execute_subscription_work(
            &backend,
            &clock,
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
        let driver =
            ManagementOpsDriver::start("node-1", "ws-1", backend, None, test_clock()).unwrap();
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
                origin_filter: None,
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

        let (a, b) = tokio::join!(driver.close(), driver.close());
        a.unwrap();
        b.unwrap();
    }

    struct RichStubManagementBackend {
        digest_node_id: Option<String>,
        caps_node_id: Option<String>,
        clock: ClockFn,
        provider_routes: Mutex<BTreeMap<String, Record>>,
        subscriptions: Mutex<Vec<SubscriptionEntry>>,
        jobs: Mutex<BTreeMap<String, Job>>,
        live_frames: Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<JobProgress>>>,
    }

    impl RichStubManagementBackend {
        fn new() -> Self {
            Self {
                digest_node_id: None,
                caps_node_id: None,
                clock: test_clock(),
                provider_routes: Mutex::new(BTreeMap::new()),
                subscriptions: Mutex::new(Vec::new()),
                jobs: Mutex::new(BTreeMap::new()),
                live_frames: Mutex::new(None),
            }
        }
    }

    #[tokio::test]
    async fn idle_paid_preview_expires_without_a_host_poll_or_confirmation() {
        let started = web_time::Instant::now();
        let clock: ClockFn = Arc::new(move || {
            Some(1_735_000_000_000 + u64::try_from(started.elapsed().as_millis()).unwrap_or(0))
        });
        let mut backend = RichStubManagementBackend::new();
        backend.caps_node_id = Some("node-clock".into());
        backend.clock = clock.clone();
        let driver =
            ManagementOpsDriver::start("node-clock", "ws-clock", Arc::new(backend), None, clock)
                .unwrap();
        let mut updates = driver.subscription_updates();
        tokio::time::timeout(Duration::from_secs(5), async {
            driver
                .dispatch_subscription(SubscriptionOpsIntent::LoadProviderGroups)
                .await
                .unwrap();
            while updates
                .next()
                .await
                .unwrap()
                .unwrap()
                .view
                .groups
                .is_empty()
            {}
            driver
                .dispatch_subscription(SubscriptionOpsIntent::RequestPaidSyncPreview {
                    provider_id: "provider-a".into(),
                    account_id: "account-clock".into(),
                    route: RouteChoiceValue::Direct,
                })
                .await
                .unwrap();
            let mut shown = false;
            loop {
                let update = updates.next().await.unwrap().unwrap();
                if let Some(preview) = update.view.paid_sync_preview {
                    assert_eq!(preview.preview_id, "idle-preview");
                    if preview.is_expired {
                        assert!(shown);
                        assert!(!preview.can_apply_pause_missing);
                        break;
                    }
                    assert!(preview.can_apply_pause_missing);
                    shown = true;
                }
            }
        })
        .await
        .expect("idle preview deadline");
        driver.close().await.unwrap();
    }

    impl ManagementBackend for RichStubManagementBackend {
        fn list_provider_groups(
            &self,
            _req: ListSubscriptionProviderGroupsRequest,
        ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
            let nid = self.caps_node_id.clone().unwrap_or_default();
            Box::pin(async move {
                Ok(api::SubscriptionProviderGroups {
                    node_id: nid,
                    groups: vec![SubscriptionProviderGroup {
                        provider: "provider-a".into(),
                        label: "Provider A".into(),
                        plugin_available: true,
                        authorized: true,
                        subscription_count: 1,
                        supports_paid_sync: true,
                        capabilities: Some(api::ProviderSchedulingCapability {
                            accounts: vec![api::SchedulingAccountStatus {
                                account_id: "account-clock".into(),
                                provider: "provider-a".into(),
                                credential_ready: true,
                                enabled: true,
                                ..Default::default()
                            }],
                            ..Default::default()
                        })
                        .into(),
                        route_ready: true,
                        ..Default::default()
                    }],
                    ..Default::default()
                })
            })
        }

        fn list_subscriptions(
            &self,
            _req: ListSubscriptionsRequest,
        ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
            let entries = self.subscriptions.lock().unwrap().clone();
            Box::pin(async move {
                Ok(api::SubscriptionEntries {
                    entries,
                    ..Default::default()
                })
            })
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
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn preview_paid_subscriptions(
            &self,
            req: PaidSubscriptionPreviewRequest,
        ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
            let clock = self.clock.clone();
            Box::pin(async move {
                let now = clock().unwrap() as i64;
                Ok(PaidSubscriptionPreview {
                    preview_id: "idle-preview".into(),
                    node_id: "node-clock".into(),
                    workspace_id: req.workspace_id,
                    provider: req.provider,
                    account_id: req.account_id,
                    complete: true,
                    created_at_ms: now,
                    expires_at_ms: now + 50,
                    ..Default::default()
                })
            })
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
            Box::pin(async {
                Ok(RouteList {
                    generation: 7,
                    direct_enabled: true,
                    ..Default::default()
                })
            })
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
            Box::pin(async { Ok(api::Jobs::default()) })
        }

        fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            let found = self.jobs.lock().unwrap().get(&req.command_id).cloned();
            Box::pin(async move { found.ok_or_else(|| ConnectError::not_found("job not found")) })
        }

        fn pause_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            Box::pin(async { Err(ConnectError::unimplemented("stub")) })
        }

        fn resume_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            let resumed = {
                let mut map = self.jobs.lock().unwrap();
                map.get_mut(&req.command_id).map(|job| {
                    job.state = "running".into();
                    job.can_pause = true;
                    job.can_resume = false;
                    job.revision = Some(job.revision.unwrap_or(1).saturating_add(1));
                    job.clone()
                })
            };
            Box::pin(async move { resumed.ok_or_else(|| ConnectError::not_found("job not found")) })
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
            _req: JobKey,
        ) -> BoxFuture<
            '_,
            Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
        > {
            let rx = self.live_frames.lock().unwrap().take();
            Box::pin(async move {
                let Some(rx) = rx else {
                    return Err(ConnectError::not_found("no watch channel"));
                };
                let stream = futures::stream::unfold(rx, |mut rx| async move {
                    let frame = rx.recv().await?;
                    Some((Ok(frame), rx))
                });
                Ok(Box::pin(stream) as BoxStream<'static, Result<JobProgress, ConnectError>>)
            })
        }

        fn get_status_digest(
            &self,
            _req: StatusDigestRequest,
        ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
            let digest_nid = self.digest_node_id.clone();
            Box::pin(async move {
                let mut digest = StatusDigest::default();
                if let Some(nid) = digest_nid {
                    digest.subscriptions.push(api::SubscriptionRunDigest {
                        subscription_id: "sub-1".into(),
                        provider_id: "provider-a".into(),
                        execution_node_id: Some(nid),
                        ..Default::default()
                    });
                }
                Ok(digest)
            })
        }

        fn get_subscription_capabilities(
            &self,
            _req: SubscriptionCapabilitiesRequest,
        ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
            let caps_nid = self.caps_node_id.clone().unwrap_or_default();
            Box::pin(async move {
                Ok(SubscriptionCapabilities {
                    node_id: caps_nid,
                    ..Default::default()
                })
            })
        }

        fn lookup_remote(&self, req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
            let found = self
                .provider_routes
                .lock()
                .unwrap()
                .get(&req.provider)
                .cloned();
            Box::pin(async move { found.ok_or_else(|| ConnectError::not_found("missing route")) })
        }

        fn mutate(&self, req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
            let mut rec = req.record.into_option().expect("mutation record required");
            rec.revision = req.expected_revision + 1;
            if let Some(record::Value::SubscriptionProviderRoute(ref v)) = rec.value {
                assert_eq!(
                    v.inherit,
                    v.route.as_option().is_none(),
                    "SubscriptionProviderRoute must satisfy inherit == route.is_none()"
                );
                self.provider_routes
                    .lock()
                    .unwrap()
                    .insert(v.provider.clone(), rec.clone());
            }
            Box::pin(async move {
                Ok(Receipt {
                    command_id: req.command_id,
                    sequence: rec.revision,
                    duplicate: false,
                    record: Some(rec).into(),
                    ..Default::default()
                })
            })
        }

        fn list_records(&self, _req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
            let records: Vec<Record> = self
                .provider_routes
                .lock()
                .unwrap()
                .values()
                .cloned()
                .collect();
            Box::pin(async move {
                Ok(Records {
                    records,
                    ..Default::default()
                })
            })
        }
    }

    #[tokio::test]
    async fn management_driver_resolves_authoritative_node_id_and_persists_route_overrides() {
        let mut raw_backend = RichStubManagementBackend::new();
        raw_backend.digest_node_id = Some("node-authoritative-99".into());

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
                manual_only: false,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: "node-authoritative-99".into(),
                parent_item_id: None,
                account_ref: None,
                initial_window: None,
            },
        };
        raw_backend
            .subscriptions
            .lock()
            .unwrap()
            .push(SubscriptionEntry {
                key: SubscriptionKey {
                    workspace_id: "ws-1".into(),
                    item_id: "sub-active-1".into(),
                    ..Default::default()
                }
                .into(),
                revision: 1,
                draft_json: serde_json::to_vec(&draft).unwrap(),
                active_run_command_id: Some("run-live-1".into()),
                active_route_choice: Some(RouteChoice {
                    selection: Some(route_choice::Selection::Node("edge-1".into())),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            });

        let backend = Arc::new(raw_backend);
        let driver = ManagementOpsDriver::start(
            "node-placeholder",
            "ws-1",
            backend.clone(),
            None,
            test_clock(),
        )
        .unwrap();
        let mut sub_updates = driver.subscription_updates();
        let mut route_updates = driver.route_updates();
        let mut act_updates = driver.activity_updates();

        // 1. Authoritative node_id resolved from get_status_digest propagates to ALL 3 domains!
        let sub_snap = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let view = item.unwrap().view;
                if view.node_id == "node-authoritative-99" {
                    return view;
                }
            }
            panic!("subscription stream ended before node_id resolved");
        })
        .await
        .unwrap();
        assert_eq!(sub_snap.node_id, "node-authoritative-99");

        let route_nid = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = route_updates.next().await {
                let view = item.unwrap().view;
                if view.node_id == "node-authoritative-99" {
                    return view.node_id;
                }
            }
            panic!("route stream ended before node_id resolved");
        })
        .await
        .unwrap();
        assert_eq!(route_nid, "node-authoritative-99");

        let act_nid = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = act_updates.next().await {
                let view = item.unwrap().view;
                if view.node_id == "node-authoritative-99" {
                    return view.node_id;
                }
            }
            panic!("activity stream ended before node_id resolved");
        })
        .await
        .unwrap();
        assert_eq!(act_nid, "node-authoritative-99");

        // 2. SetProviderOverride & ClearProviderOverride persist via ManagementBackend::mutate
        //    AND LoadRoutes populates `frozen_active_routes` from live active runs!
        driver
            .dispatch_route(RouteOpsIntent::SetProviderOverride {
                provider_id: "provider-a".into(),
                route: RouteChoiceValue::Direct,
            })
            .await
            .unwrap();
        let after_set = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = route_updates.next().await {
                let view = item.unwrap().view;
                if view.provider_overrides.get("provider-a") == Some(&RouteChoiceValue::Direct) {
                    return view;
                }
            }
            panic!("route stream ended before override persisted");
        })
        .await
        .unwrap();
        assert_eq!(
            after_set.provider_overrides.get("provider-a"),
            Some(&RouteChoiceValue::Direct)
        );
        assert!(
            backend
                .provider_routes
                .lock()
                .unwrap()
                .contains_key("provider-a"),
            "override MUST be persisted in ManagementBackend store"
        );

        driver
            .dispatch_route(RouteOpsIntent::LoadRoutes)
            .await
            .unwrap();
        let loaded_routes = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = route_updates.next().await {
                let view = item.unwrap().view;
                if view.frozen_active_routes.contains_key("run-live-1") {
                    return view;
                }
            }
            panic!("route stream ended before frozen_active_routes hydrated");
        })
        .await
        .unwrap();
        assert_eq!(
            loaded_routes.frozen_active_routes.get("run-live-1"),
            Some(&RouteChoiceValue::Node {
                node_id: "edge-1".into(),
            })
        );

        driver
            .dispatch_route(RouteOpsIntent::ClearProviderOverride {
                provider_id: "provider-a".into(),
            })
            .await
            .unwrap();
        let after_clear = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = route_updates.next().await {
                let view = item.unwrap().view;
                if !view.provider_overrides.contains_key("provider-a") {
                    return view;
                }
            }
            panic!("route stream ended before ClearProviderOverride settled");
        })
        .await
        .unwrap();
        assert!(!after_clear.provider_overrides.contains_key("provider-a"));

        driver.close().await.unwrap();
    }

    #[tokio::test]
    async fn management_driver_forwards_progress_settlement_focus_and_ticks_staleness() {
        let (frame_tx, frame_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut raw_backend = RichStubManagementBackend::new();
        raw_backend.caps_node_id = Some("node-live-7".into());
        *raw_backend.live_frames.lock().unwrap() = Some(frame_rx);

        let draft = SubscriptionDraft {
            kind: SubscriptionKind::PublicIdentity,
            title: "Creator".into(),
            external_id: ExternalId {
                namespace: "creator".into(),
                value: "c-live".into(),
            },
            source_provider: "provider-a".into(),
            config: SubscriptionConfig {
                enabled: true,
                interval_secs: 3600,
                manual_only: false,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: "node-live-7".into(),
                parent_item_id: None,
                account_ref: None,
                initial_window: None,
            },
        };
        raw_backend
            .subscriptions
            .lock()
            .unwrap()
            .push(SubscriptionEntry {
                key: SubscriptionKey {
                    workspace_id: "ws-1".into(),
                    item_id: "sub-live".into(),
                    ..Default::default()
                }
                .into(),
                revision: 1,
                draft_json: serde_json::to_vec(&draft).unwrap(),
                active_run_command_id: Some("run-stream-1".into()),
                active_route_choice: Some(RouteChoice {
                    selection: Some(route_choice::Selection::Direct(true)),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            });
        raw_backend.jobs.lock().unwrap().insert(
            "job-offpage-9".into(),
            Job {
                command_id: "job-offpage-9".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                state: "completed".into(),
                revision: Some(4),
                attempt: Some(1),
                ..Default::default()
            },
        );

        let backend = Arc::new(raw_backend);
        let driver =
            ManagementOpsDriver::start("node-live-7", "ws-1", backend, None, test_clock()).unwrap();
        let mut sub_updates = driver.subscription_updates();
        let mut act_updates = driver.activity_updates();

        // Load groups & group page so `sub-live` (with active_run_command_id = "run-stream-1") is present.
        driver
            .dispatch_subscription(SubscriptionOpsIntent::LoadProviderGroups)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                if !item.unwrap().view.groups.is_empty() {
                    return;
                }
            }
        })
        .await
        .unwrap();
        driver
            .dispatch_subscription(SubscriptionOpsIntent::LoadGroupPage {
                provider_id: "provider-a".into(),
                reset: true,
            })
            .await
            .unwrap();
        let loaded_sub = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let view = item.unwrap().view;
                if view.groups.iter().any(|g| !g.entries.is_empty()) {
                    return view;
                }
            }
            panic!("missing subscription row");
        })
        .await
        .unwrap();
        let obs_key = loaded_sub.groups[0].entries[0]
            .observation_key
            .clone()
            .expect("active subscription must expose canonical observation_key");
        assert_eq!(obs_key.namespace, "trove");
        assert_eq!(obs_key.run_command_id, "run-stream-1");

        // Acquire observation & send ONE live frame -> forwards live_progress into SubscriptionOps!
        driver
            .dispatch_activity(ActivityIntent::AcquireObservation {
                key: obs_key.clone(),
                observer_id: "sub-row".into(),
            })
            .await
            .unwrap();
        frame_tx
            .send(JobProgress {
                command_id: "run-stream-1".into(),
                observation_status: ProgressObservationStatus::Live.into(),
                state: TaskState::Running.into(),
                phase: TaskPhase::Transfer.into(),
                attempt: Some(1),
                generation: 1,
                sequence: 1,
                observation_id: Some("obs-live-1".into()),
                percent: Some(42),
                eta_seconds: Some(30),
                ..Default::default()
            })
            .unwrap();

        let sub_with_progress = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let view = item.unwrap().view;
                if let Some(row) = view.groups.first().and_then(|g| g.entries.first())
                    && row.live_progress.as_ref().and_then(|p| p.percent) == Some(42)
                {
                    return view;
                }
            }
            panic!("SubscriptionOps did not receive forwarded live progress");
        })
        .await
        .unwrap();
        assert!(sub_with_progress.groups[0].entries[0].can_cancel_active_job);

        // Leave stream silent for > 1.0s WITHOUT sending any new frames ->
        // driver's periodic staleness ticker MUST mark `observation_stale: true` within <= 2.5s!
        let stale_act = tokio::time::timeout(Duration::from_millis(2500), async {
            while let Some(item) = act_updates.next().await {
                let view = item.unwrap().view;
                if view.jobs.iter().any(|j| {
                    j.run_command_id == "run-stream-1"
                        && j.progress.observation_stale
                        && j.progress.eta_seconds.is_none()
                }) {
                    return view;
                }
            }
            panic!("ActivitySession never transitioned to stale under silent stream");
        })
        .await
        .expect("silent stream must transition to observation_stale via periodic ticker");
        assert!(
            stale_act
                .jobs
                .iter()
                .any(|j| j.run_command_id == "run-stream-1" && j.progress.observation_stale)
        );

        // Terminal frame settles job -> SubscriptionOps clears active RunNow & cancel controls!
        frame_tx
            .send(JobProgress {
                command_id: "run-stream-1".into(),
                observation_status: ProgressObservationStatus::Completed.into(),
                state: TaskState::Succeeded.into(),
                phase: TaskPhase::Done.into(),
                attempt: Some(1),
                generation: 1,
                sequence: 2,
                observation_id: Some("obs-live-1".into()),
                percent: Some(100),
                ..Default::default()
            })
            .unwrap();
        drop(frame_tx);

        let settled_sub = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let view = item.unwrap().view;
                if let Some(row) = view.groups.first().and_then(|g| g.entries.first())
                    && !row.can_cancel_active_job
                    && row.active_run_command_id.is_none()
                {
                    return view;
                }
            }
            panic!("SubscriptionOps did not clear cancel controls on terminal settlement");
        })
        .await
        .unwrap();
        assert!(settled_sub.groups[0].entries[0].live_progress.is_none());

        // FocusOrLoadJob fetches off-page job via GetJob, adds it to jobs, and expands it!
        driver
            .dispatch_activity(ActivityIntent::FocusOrLoadJob {
                run_command_id: "job-offpage-9".into(),
            })
            .await
            .unwrap();
        let focused = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = act_updates.next().await {
                let view = item.unwrap().view;
                if view
                    .jobs
                    .iter()
                    .any(|j| j.run_command_id == "job-offpage-9" && j.expanded)
                {
                    return view;
                }
            }
            panic!("FocusOrLoadJob did not load and expand off-page job");
        })
        .await
        .unwrap();
        assert_eq!(
            focused.focused_run_command_id.as_deref(),
            Some("job-offpage-9")
        );

        driver.close().await.unwrap();
    }

    #[tokio::test]
    async fn management_driver_resumes_paused_job_refreshes_settled_stats_and_maps_paid_preview_warnings()
     {
        let raw_backend = RichStubManagementBackend::new();
        raw_backend.jobs.lock().unwrap().insert(
            "job-paused-1".into(),
            Job {
                command_id: "job-paused-1".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                state: "paused".into(),
                can_pause: false,
                can_resume: true,
                revision: Some(2),
                attempt: Some(1),
                ..Default::default()
            },
        );
        let draft = SubscriptionDraft {
            kind: SubscriptionKind::PublicIdentity,
            title: "Creator Nine".into(),
            external_id: ExternalId {
                namespace: "creator".into(),
                value: "c-9".into(),
            },
            source_provider: "provider-a".into(),
            config: SubscriptionConfig {
                enabled: true,
                interval_secs: 3600,
                manual_only: false,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: "node-1".into(),
                parent_item_id: None,
                account_ref: None,
                initial_window: None,
            },
        };
        raw_backend
            .subscriptions
            .lock()
            .unwrap()
            .push(SubscriptionEntry {
                key: SubscriptionKey {
                    workspace_id: "ws-1".into(),
                    item_id: "sub-stats".into(),
                    ..Default::default()
                }
                .into(),
                revision: 9,
                draft_json: serde_json::to_vec(&draft).unwrap(),
                runtime: api::SubscriptionRuntimeState {
                    next_check_at_ms: Some(12_345_000),
                    ..Default::default()
                }
                .into(),
                last_settled_run: SubscriptionLastRun {
                    command_id: "run-final-9".into(),
                    started_at_ms: 1000,
                    finished_at_ms: Some(2000),
                    state: "completed".into(),
                    published: 11,
                    failed: 0,
                    skipped: 2,
                    projection_quarantined: 1,
                    diagnostic_label: None,
                    ..Default::default()
                }
                .into(),
                settled_quarantine_count: Some(1),
                ..Default::default()
            });

        let backend = Arc::new(raw_backend);

        // 1. `execute_subscription_work(RefreshSubscriptionStats)` returns Plane 2/4 final stats!
        let clock = test_clock();
        let stats_reply = execute_subscription_work(
            backend.as_ref(),
            &clock,
            SubscriptionOpsWork::RefreshSubscriptionStats {
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                subscription_id: "sub-stats".into(),
                target_run_command_id: None,
                attempt: 0,
            },
        )
        .await;
        match stats_reply {
            SubscriptionOpsReply::SubscriptionStatsRefreshed {
                subscription_id,
                revision,
                next_check_at_ms,
                last_settled_run,
                settled_quarantine_count,
                ..
            } => {
                assert_eq!(subscription_id, "sub-stats");
                assert_eq!(revision, Some(9));
                assert_eq!(next_check_at_ms, Some(12_345_000));
                assert_eq!(settled_quarantine_count, 1);
                assert_eq!(last_settled_run.unwrap().published, 11);
            }
            other => panic!("expected SubscriptionStatsRefreshed, got {other:?}"),
        }

        // 2. `wire_paid_preview_to_state` maps `indeterminate_count` and `warnings` cleanly!
        let mapped_preview = wire_paid_preview_to_state(PaidSubscriptionPreview {
            preview_id: "pv-c03".into(),
            node_id: "node-1".into(),
            workspace_id: "ws-1".into(),
            provider: "provider-a".into(),
            account_id: "acct-1".into(),
            batch_id: "batch-1".into(),
            rule_version: 1,
            created_at_ms: 1000,
            expires_at_ms: 9000,
            complete: true,
            indeterminate_count: 3,
            warnings: vec!["3 indeterminate rows".into()],
            ..Default::default()
        });
        assert_eq!(mapped_preview.indeterminate_count, 3);
        assert_eq!(
            mapped_preview.warnings,
            vec!["3 indeterminate rows".to_owned()]
        );

        // 3. Real `resume_job` through `ManagementOpsDriver` transitions paused job to Running!
        let driver =
            ManagementOpsDriver::start("node-1", "ws-1", backend, None, test_clock()).unwrap();
        let mut act_updates = driver.activity_updates();
        driver
            .dispatch_activity(ActivityIntent::FocusOrLoadJob {
                run_command_id: "job-paused-1".into(),
            })
            .await
            .unwrap();
        let loaded = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = act_updates.next().await {
                let view = item.unwrap().view;
                if view
                    .jobs
                    .iter()
                    .any(|j| j.run_command_id == "job-paused-1" && j.supports_resume)
                {
                    return view;
                }
            }
            panic!("paused job did not load");
        })
        .await
        .unwrap();
        assert_eq!(loaded.jobs[0].progress.state, ObservedJobState::Paused);

        driver
            .dispatch_activity(ActivityIntent::ResumeJob {
                run_command_id: "job-paused-1".into(),
            })
            .await
            .unwrap();
        let resumed = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = act_updates.next().await {
                let view = item.unwrap().view;
                if let Some(job) = view
                    .jobs
                    .iter()
                    .find(|j| j.run_command_id == "job-paused-1")
                    && job.progress.state == ObservedJobState::Running
                {
                    return view;
                }
            }
            panic!("ResumeJob did not transition paused job back to Running");
        })
        .await
        .unwrap();
        assert!(resumed.last_error.is_none());
        let job_row = resumed
            .jobs
            .iter()
            .find(|j| j.run_command_id == "job-paused-1")
            .unwrap();
        assert_eq!(job_row.durable_revision, Some(3));
        assert!(job_row.supports_pause);
        assert!(!job_row.supports_resume);

        driver.close().await.unwrap();
    }

    #[tokio::test]
    async fn management_driver_prunes_obsolete_run_mapping_and_ignores_late_settlement_for_older_run()
     {
        let raw_backend = RichStubManagementBackend::new();
        let (_frame_tx, frame_rx) = tokio::sync::mpsc::unbounded_channel();
        *raw_backend.live_frames.lock().unwrap() = Some(frame_rx);
        let draft = SubscriptionDraft {
            kind: SubscriptionKind::PublicIdentity,
            title: "Creator Overlap".into(),
            external_id: ExternalId {
                namespace: "creator".into(),
                value: "c-overlap".into(),
            },
            source_provider: "provider-a".into(),
            config: SubscriptionConfig {
                enabled: true,
                interval_secs: 3600,
                manual_only: false,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: "node-1".into(),
                parent_item_id: None,
                account_ref: None,
                initial_window: None,
            },
        };
        raw_backend
            .subscriptions
            .lock()
            .unwrap()
            .push(SubscriptionEntry {
                key: SubscriptionKey {
                    workspace_id: "ws-1".into(),
                    item_id: "sub-overlap".into(),
                    ..Default::default()
                }
                .into(),
                revision: 1,
                draft_json: serde_json::to_vec(&draft).unwrap(),
                active_run_command_id: Some("run-1".into()),
                ..Default::default()
            });
        let backend = Arc::new(raw_backend);
        let driver =
            ManagementOpsDriver::start("node-1", "ws-1", backend.clone(), None, test_clock())
                .unwrap();
        let mut sub_updates = driver.subscription_updates();

        driver
            .dispatch_subscription(SubscriptionOpsIntent::LoadProviderGroups)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                if !item.unwrap().view.groups.is_empty() {
                    return;
                }
            }
        })
        .await
        .unwrap();
        driver
            .dispatch_subscription(SubscriptionOpsIntent::LoadGroupPage {
                provider_id: "provider-a".into(),
                reset: true,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                if item
                    .unwrap()
                    .view
                    .groups
                    .iter()
                    .any(|g| !g.entries.is_empty())
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        // Start newer `run-2` on `sub-overlap` so `run-1` is now superseded!
        driver
            .dispatch_subscription(SubscriptionOpsIntent::SyncLiveProgress {
                subscription_id: "sub-overlap".into(),
                run_command_id: Some("run-2".into()),
                progress: Some(SubscriptionLiveProgress {
                    run_command_id: "run-2".into(),
                    phase: "download".into(),
                    percent: Some(33),
                    rate_per_sec: Some(500.0),
                    eta_seconds: Some(10),
                    stale: false,
                }),
                settled: false,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let view = item.unwrap().view;
                if let Some(row) = view.groups.first().and_then(|g| g.entries.first())
                    && row.active_run_command_id.as_deref() == Some("run-2")
                    && row.live_progress.as_ref().and_then(|p| p.percent) == Some(33)
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        driver
            .dispatch_activity(ActivityIntent::AcquireObservation {
                key: JobObservationKey {
                    node_id: "node-1".into(),
                    workspace_id: "ws-1".into(),
                    namespace: "trove".into(),
                    run_command_id: "run-2".into(),
                },
                observer_id: "panel".into(),
            })
            .await
            .unwrap();

        // Feed a LATE terminal progress frame for older `run-1` into ActivitySession!
        driver
            .dispatch_activity(ActivityIntent::ReceiveProgressFrame {
                watch_generation: 1,
                key: JobObservationKey {
                    node_id: "node-1".into(),
                    workspace_id: "ws-1".into(),
                    namespace: "trove".into(),
                    run_command_id: "run-1".into(),
                },
                progress: Box::new(JobProgressView {
                    watermark: ObservationWatermark {
                        attempt: 1,
                        generation: 1,
                        sequence: 10,
                        stage_instance: 1,
                        observation_id: "obs-old".into(),
                    },
                    observation_status: ObservationLifecycleStatus::Completed,
                    state: ObservedJobState::Succeeded,
                    phase: "done".into(),
                    display_percent: Some(100),
                    ..JobProgressView::default()
                }),
                active_targets: Vec::new(),
            })
            .await
            .unwrap();

        // Feed a live progress update for `run-2` and verify `run-2` is completely intact!
        driver
            .dispatch_activity(ActivityIntent::ReceiveProgressFrame {
                watch_generation: 1,
                key: JobObservationKey {
                    node_id: "node-1".into(),
                    workspace_id: "ws-1".into(),
                    namespace: "trove".into(),
                    run_command_id: "run-2".into(),
                },
                progress: Box::new(JobProgressView {
                    watermark: ObservationWatermark {
                        attempt: 1,
                        generation: 1,
                        sequence: 2,
                        stage_instance: 1,
                        observation_id: "obs-new".into(),
                    },
                    observation_status: ObservationLifecycleStatus::Live,
                    state: ObservedJobState::Running,
                    phase: "download".into(),
                    display_percent: Some(67),
                    ..JobProgressView::default()
                }),
                active_targets: Vec::new(),
            })
            .await
            .unwrap();

        let sub_after = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let view = item.unwrap().view;
                if let Some(row) = view.groups.first().and_then(|g| g.entries.first())
                    && row.live_progress.as_ref().and_then(|p| p.percent) == Some(67)
                {
                    return view;
                }
            }
            panic!(
                "run-2 progress must remain live and advance to 67% after late run-1 settlement"
            );
        })
        .await
        .unwrap();
        let row = &sub_after.groups[0].entries[0];
        assert_eq!(row.active_run_command_id.as_deref(), Some("run-2"));
        assert!(row.can_cancel_active_job);

        driver.close().await.unwrap();
    }

    // ========================================================================
    // Remediation Regression Suite (Live Management Ops Driver)
    // ========================================================================

    #[tokio::test]
    async fn management_driver_route_override_uses_canonical_uuid_and_paid_preview_never_falls_back_to_direct()
     {
        struct StrictRouteBackend {
            routes: Mutex<BTreeMap<String, Record>>,
            mutation_command_ids: Mutex<Vec<String>>,
            preview_routes: Mutex<Vec<Option<RouteChoice>>>,
        }

        impl ManagementBackend for StrictRouteBackend {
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
                Box::pin(async { Err(ConnectError::unimplemented("stub")) })
            }
            fn preview_paid_subscriptions(
                &self,
                req: PaidSubscriptionPreviewRequest,
            ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
                let wire_route = req.route.into_option();
                self.preview_routes.lock().unwrap().push(wire_route.clone());
                // Real server rejects empty route when provider/account has no route rather than
                // auto-falling back to Direct!
                Box::pin(async move {
                    if wire_route.is_none() {
                        return Err(ConnectError::failed_precondition(
                            "no effective route configured; direct fallback is forbidden",
                        ));
                    }
                    Ok(PaidSubscriptionPreview {
                        preview_id: "pv-1".into(),
                        workspace_id: req.workspace_id,
                        provider: req.provider,
                        account_id: req.account_id,
                        complete: true,
                        ..Default::default()
                    })
                })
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
                Box::pin(async {
                    Ok(RouteList {
                        nodes: vec![api::RouteNode {
                            id: "node-2".into(),
                            name: "Node 2".into(),
                            enabled: true,
                            ..Default::default()
                        }],
                        pools: vec![api::RoutePool {
                            id: "pool-east".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    })
                })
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
            fn refresh_routes(
                &self,
                _req: RouteRefresh,
            ) -> BoxFuture<'_, Result<(), ConnectError>> {
                Box::pin(async { Ok(()) })
            }
            fn list_jobs(&self, _req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
                Box::pin(async { Ok(api::Jobs::default()) })
            }
            fn get_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                Box::pin(async { Err(ConnectError::not_found("stub")) })
            }
            fn pause_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                Box::pin(async { Err(ConnectError::unimplemented("stub")) })
            }
            fn resume_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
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
                _req: JobKey,
            ) -> BoxFuture<
                '_,
                Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
            > {
                Box::pin(async { Err(ConnectError::not_found("stub")) })
            }
            fn get_status_digest(
                &self,
                _req: StatusDigestRequest,
            ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
                Box::pin(async { Ok(StatusDigest::default()) })
            }
            fn get_subscription_capabilities(
                &self,
                _req: SubscriptionCapabilitiesRequest,
            ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
                Box::pin(async { Ok(SubscriptionCapabilities::default()) })
            }
            fn lookup_remote(&self, req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
                let found = self.routes.lock().unwrap().get(&req.provider).cloned();
                Box::pin(async move { found.ok_or_else(|| ConnectError::not_found("missing")) })
            }
            fn mutate(&self, req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
                // Enforce the EXACT canonical UUID validation `trove-management` runs!
                if uuid::Uuid::parse_str(&req.command_id).is_err() {
                    return Box::pin(async move {
                        Err(ConnectError::invalid_argument(format!(
                            "command_id `{}` is not a valid canonical UUID",
                            req.command_id
                        )))
                    });
                }
                self.mutation_command_ids
                    .lock()
                    .unwrap()
                    .push(req.command_id.clone());
                let mut rec = req.record.into_option().unwrap();
                rec.revision = req.expected_revision + 1;
                if let Some(record::Value::SubscriptionProviderRoute(ref v)) = rec.value {
                    self.routes
                        .lock()
                        .unwrap()
                        .insert(v.provider.clone(), rec.clone());
                }
                Box::pin(async move {
                    Ok(Receipt {
                        command_id: req.command_id,
                        record: Some(rec).into(),
                        ..Default::default()
                    })
                })
            }
            fn list_records(&self, _req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
                let recs: Vec<Record> = self.routes.lock().unwrap().values().cloned().collect();
                Box::pin(async move {
                    Ok(Records {
                        records: recs,
                        next: String::new(),
                        ..Default::default()
                    })
                })
            }
        }

        let backend = StrictRouteBackend {
            routes: Mutex::new(BTreeMap::new()),
            mutation_command_ids: Mutex::new(Vec::new()),
            preview_routes: Mutex::new(Vec::new()),
        };

        // 1. Set node override -> succeeds with canonical UUID!
        let r1 = execute_route_work(
            &backend,
            RouteOpsWork::PersistProviderRouteOverride {
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                route: Some(RouteChoiceValue::Node {
                    node_id: "node-2".into(),
                }),
            },
        )
        .await;
        assert_eq!(
            r1,
            RouteOpsReply::ProviderRouteOverridePersisted {
                provider_id: "provider-a".into(),
                route: Some(RouteChoiceValue::Node {
                    node_id: "node-2".into(),
                }),
            }
        );

        // 2. Switch to pool override -> succeeds with canonical UUID!
        let r2 = execute_route_work(
            &backend,
            RouteOpsWork::PersistProviderRouteOverride {
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                route: Some(RouteChoiceValue::Pool {
                    pool_id: "pool-east".into(),
                }),
            },
        )
        .await;
        assert_eq!(
            r2,
            RouteOpsReply::ProviderRouteOverridePersisted {
                provider_id: "provider-a".into(),
                route: Some(RouteChoiceValue::Pool {
                    pool_id: "pool-east".into(),
                }),
            }
        );

        // 3. Clear override (None -> inherit) -> succeeds with canonical UUID!
        let r3 = execute_route_work(
            &backend,
            RouteOpsWork::PersistProviderRouteOverride {
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                route: None,
            },
        )
        .await;
        assert_eq!(
            r3,
            RouteOpsReply::ProviderRouteOverridePersisted {
                provider_id: "provider-a".into(),
                route: None,
            }
        );

        // 4. Reopen/list routes reflects cleared override cleanly!
        let listed = execute_route_work(
            &backend,
            RouteOpsWork::ListRoutes {
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
            },
        )
        .await;
        match listed {
            RouteOpsReply::RoutesLoaded {
                provider_overrides, ..
            } => {
                assert_eq!(
                    provider_overrides
                        .as_ref()
                        .and_then(|m| m.get("provider-a")),
                    None
                );
            }
            other => panic!("expected RoutesLoaded, got {other:?}"),
        }

        // All 3 mutations used strictly canonical UUIDs (zero `"route-override-"` prefixes)!
        {
            let cmd_ids = backend.mutation_command_ids.lock().unwrap();
            assert_eq!(cmd_ids.len(), 3);
            for id in cmd_ids.iter() {
                assert!(uuid::Uuid::parse_str(id).is_ok());
                assert!(!id.starts_with("route-override-"));
            }
        }

        // 5. Empty-route (`RouteChoiceValue::Inherit`) paid-sync preview MUST NOT auto-fallback to Direct!
        let clock = test_clock();
        let preview_reply = execute_subscription_work(
            &backend,
            &clock,
            SubscriptionOpsWork::PreviewPaidSync {
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                account_id: "acct-1".into(),
                route: RouteChoiceValue::Inherit,
            },
        )
        .await;
        assert!(matches!(
            preview_reply,
            SubscriptionOpsReply::Failed { ref error, .. }
                if error.code == crate::error::UiErrorCode::FailedPrecondition
        ));
        assert_eq!(
            *backend.preview_routes.lock().unwrap(),
            vec![None],
            "Inherit route MUST pass None on wire and NEVER auto-fallback to Direct"
        );
    }

    #[tokio::test]
    async fn management_driver_deferred_duplicate_run_now_preserves_original_pending_id_for_withdraw_and_wakeup()
     {
        struct DeferredRunNowBackend {
            pending_cmd: Mutex<Option<String>>,
            woken_run_id: Mutex<Option<String>>,
            requests_seen: Mutex<Vec<(String, bool, bool, bool)>>,
        }

        impl ManagementBackend for DeferredRunNowBackend {
            fn list_provider_groups(
                &self,
                _req: ListSubscriptionProviderGroupsRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
                Box::pin(async {
                    Ok(api::SubscriptionProviderGroups {
                        node_id: "node-1".into(),
                        workspace_id: "ws-1".into(),
                        groups: vec![SubscriptionProviderGroup {
                            provider: "provider-a".into(),
                            label: "Provider A".into(),
                            plugin_available: true,
                            authorized: true,
                            subscription_count: 1,
                            route_ready: true,
                            ..Default::default()
                        }],
                        ..Default::default()
                    })
                })
            }
            fn list_subscriptions(
                &self,
                _req: ListSubscriptionsRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
                let draft = SubscriptionDraft {
                    kind: SubscriptionKind::PublicIdentity,
                    title: "Busy Creator".into(),
                    external_id: ExternalId {
                        namespace: "creator".into(),
                        value: "busy-1".into(),
                    },
                    source_provider: "provider-a".into(),
                    config: SubscriptionConfig {
                        enabled: true,
                        interval_secs: 3600,
                        manual_only: false,
                        filters: SubscriptionFilters::default(),
                        route_policy: SubscriptionRoute::Direct,
                        execution_node_id: "node-1".into(),
                        parent_item_id: None,
                        account_ref: None,
                        initial_window: None,
                    },
                };
                Box::pin(async move {
                    Ok(api::SubscriptionEntries {
                        entries: vec![SubscriptionEntry {
                            key: SubscriptionKey {
                                workspace_id: "ws-1".into(),
                                item_id: "sub-busy".into(),
                                ..Default::default()
                            }
                            .into(),
                            draft_json: serde_json::to_vec(&draft).unwrap(),
                            revision: 3,
                            active_run_command_id: Some("blocking-run-1".into()),
                            ..Default::default()
                        }],
                        next: String::new(),
                        ..Default::default()
                    })
                })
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
                req: RunSubscriptionNowRequest,
            ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
                // Exact mirror of `crates/trove-management/src/store/subscriptions/manual.rs#L388`!
                self.requests_seen.lock().unwrap().push((
                    req.command_id.clone(),
                    req.defer,
                    req.query,
                    req.cancel,
                ));
                let mut pending = self.pending_cmd.lock().unwrap();
                let woken = self.woken_run_id.lock().unwrap().clone();
                let receipt = if req.cancel {
                    assert_eq!(
                        pending.as_deref(),
                        Some(req.command_id.as_str()),
                        "withdraw MUST target the server-returned original pending_request_id"
                    );
                    *pending = None;
                    RunSubscriptionNowReceipt {
                        command_id: req.command_id,
                        status: "cancelled".into(),
                        ..Default::default()
                    }
                } else if req.query {
                    if let Some(run_id) = woken {
                        assert_eq!(
                            pending.as_deref(),
                            Some(req.command_id.as_str()),
                            "auto-wakeup query MUST use the original pending_request_id"
                        );
                        *pending = None;
                        RunSubscriptionNowReceipt {
                            command_id: req.command_id,
                            status: "accepted".into(),
                            run_command_id: run_id,
                            ..Default::default()
                        }
                    } else {
                        RunSubscriptionNowReceipt {
                            command_id: req.command_id,
                            status: "deferred".into(),
                            reason: "conflicting_run".into(),
                            blocking_run_command_id: Some("blocking-run-1".into()),
                            pending: true,
                            ..Default::default()
                        }
                    }
                } else if let Some(existing) = pending.clone() {
                    // Duplicate RunNow click while pending wakeup already exists!
                    RunSubscriptionNowReceipt {
                        command_id: req.command_id,
                        status: "deferred".into(),
                        reason: "pending_check".into(),
                        deferred_reason: Some("pending_check".into()),
                        blocking_run_command_id: Some("blocking-run-1".into()),
                        pending: false,
                        pending_command_id: Some(existing),
                        ..Default::default()
                    }
                } else {
                    *pending = Some(req.command_id.clone());
                    RunSubscriptionNowReceipt {
                        command_id: req.command_id,
                        status: "deferred".into(),
                        reason: "conflicting_run".into(),
                        deferred_reason: Some("conflicting_run".into()),
                        blocking_run_command_id: Some("blocking-run-1".into()),
                        pending: true,
                        ..Default::default()
                    }
                };
                Box::pin(async move { Ok(receipt) })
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
            fn refresh_routes(
                &self,
                _req: RouteRefresh,
            ) -> BoxFuture<'_, Result<(), ConnectError>> {
                Box::pin(async { Ok(()) })
            }
            fn list_jobs(&self, _req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
                Box::pin(async { Ok(api::Jobs::default()) })
            }
            fn get_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                Box::pin(async { Err(ConnectError::not_found("stub")) })
            }
            fn pause_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                Box::pin(async { Err(ConnectError::unimplemented("stub")) })
            }
            fn resume_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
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
                _req: JobKey,
            ) -> BoxFuture<
                '_,
                Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
            > {
                Box::pin(async { Err(ConnectError::not_found("stub")) })
            }
            fn get_status_digest(
                &self,
                _req: StatusDigestRequest,
            ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
                Box::pin(async { Ok(StatusDigest::default()) })
            }
            fn get_subscription_capabilities(
                &self,
                _req: SubscriptionCapabilitiesRequest,
            ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
                Box::pin(async { Ok(SubscriptionCapabilities::default()) })
            }
            fn lookup_remote(
                &self,
                _req: RemoteKey,
            ) -> BoxFuture<'_, Result<Record, ConnectError>> {
                Box::pin(async { Err(ConnectError::not_found("stub")) })
            }
            fn mutate(&self, _req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
                Box::pin(async { Err(ConnectError::unimplemented("stub")) })
            }
            fn list_records(&self, _req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
                Box::pin(async { Ok(Records::default()) })
            }
        }

        let backend = Arc::new(DeferredRunNowBackend {
            pending_cmd: Mutex::new(None),
            woken_run_id: Mutex::new(None),
            requests_seen: Mutex::new(Vec::new()),
        });
        let driver =
            ManagementOpsDriver::start("node-1", "ws-1", backend.clone(), None, test_clock())
                .unwrap();
        let mut sub_updates = driver.subscription_updates();

        driver
            .dispatch_subscription(SubscriptionOpsIntent::LoadProviderGroups)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                if !item.unwrap().view.groups.is_empty() {
                    return;
                }
            }
        })
        .await
        .unwrap();
        driver
            .dispatch_subscription(SubscriptionOpsIntent::LoadGroupPage {
                provider_id: "provider-a".into(),
                reset: true,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                if item
                    .unwrap()
                    .view
                    .groups
                    .first()
                    .is_some_and(|g| !g.entries.is_empty())
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        // Case 1: Busy -> RunNow #1 (deferred) -> RunNow #2 (duplicate click returns original
        // pending_command_id) -> verify original pending_request_id retained -> Withdraw succeeds!
        driver
            .dispatch_subscription(SubscriptionOpsIntent::RunNow {
                request_id: "req-orig-1".into(),
                subscription_id: "sub-busy".into(),
                expected_revision: 3,
                defer: true,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let v = item.unwrap().view;
                if let Some(row) = v.groups.first().and_then(|g| g.entries.first())
                    && matches!(
                        row.run_now,
                        Some(RunNowState::Deferred {
                            pending_wakeup: true,
                            ..
                        })
                    )
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        // Duplicate second click with new request_id `req-dup-2`!
        driver
            .dispatch_subscription(SubscriptionOpsIntent::RunNow {
                request_id: "req-dup-2".into(),
                subscription_id: "sub-busy".into(),
                expected_revision: 3,
                defer: true,
            })
            .await
            .unwrap();
        let after_dup = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let v = item.unwrap().view;
                if let Some(row) = v.groups.first().and_then(|g| g.entries.first())
                    && matches!(
                        row.run_now.as_ref(),
                        Some(RunNowState::Deferred { reason, .. }) if reason == "pending_check"
                    )
                {
                    return v;
                }
            }
            panic!("expected deferred pending_check receipt");
        })
        .await
        .unwrap();
        let row_dup = &after_dup.groups[0].entries[0];
        assert!(row_dup.can_withdraw_pending);
        assert_eq!(
            row_dup
                .run_now
                .as_ref()
                .and_then(RunNowState::pending_request_id),
            Some("req-orig-1"),
            "duplicate RunNow click MUST preserve server-returned original pending_request_id"
        );
        assert_eq!(
            row_dup.run_now.as_ref().map(RunNowState::request_id),
            Some("req-orig-1")
        );

        // Withdraw succeeds using preserved original `req-orig-1`!
        driver
            .dispatch_subscription(SubscriptionOpsIntent::WithdrawPendingRunNow {
                subscription_id: "sub-busy".into(),
                request_id: "req-orig-1".into(),
                expected_revision: 3,
            })
            .await
            .unwrap();
        let after_withdraw = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let v = item.unwrap().view;
                if let Some(row) = v.groups.first().and_then(|g| g.entries.first())
                    && matches!(row.run_now, Some(RunNowState::Cancelled { .. }))
                {
                    return v;
                }
            }
            panic!("expected Cancelled after WithdrawPendingRunNow");
        })
        .await
        .unwrap();
        assert!(!after_withdraw.groups[0].entries[0].can_withdraw_pending);

        // Case 2: Busy -> RunNow #1 (`req-auto-1`) -> duplicate click (`req-auto-dup-2`) ->
        // auto-wakeup produces matching `woken-run-77` via `ReconcileRunNow`!
        driver
            .dispatch_subscription(SubscriptionOpsIntent::RunNow {
                request_id: "req-auto-1".into(),
                subscription_id: "sub-busy".into(),
                expected_revision: 3,
                defer: true,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let v = item.unwrap().view;
                if let Some(row) = v.groups.first().and_then(|g| g.entries.first())
                    && matches!(
                        row.run_now.as_ref(),
                        Some(RunNowState::Deferred { request_id, .. }) if request_id == "req-auto-1"
                    )
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        driver
            .dispatch_subscription(SubscriptionOpsIntent::RunNow {
                request_id: "req-auto-dup-2".into(),
                subscription_id: "sub-busy".into(),
                expected_revision: 3,
                defer: true,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let v = item.unwrap().view;
                if let Some(row) = v.groups.first().and_then(|g| g.entries.first())
                    && matches!(
                        row.run_now.as_ref(),
                        Some(RunNowState::Deferred { reason, .. }) if reason == "pending_check"
                    )
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        // Blocking run finishes & scheduler auto-wakes `req-auto-1` -> `woken-run-77`!
        *backend.woken_run_id.lock().unwrap() = Some("woken-run-77".into());
        driver
            .dispatch_subscription(SubscriptionOpsIntent::ReconcileRunNow)
            .await
            .unwrap();
        let after_wakeup = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let v = item.unwrap().view;
                if let Some(row) = v.groups.first().and_then(|g| g.entries.first())
                    && matches!(
                        row.run_now.as_ref(),
                        Some(RunNowState::Accepted { run_command_id, .. }) if run_command_id == "woken-run-77"
                    )
                {
                    return v;
                }
            }
            panic!("expected ReconcileRunNow to link auto-woken run woken-run-77");
        })
        .await
        .unwrap();
        assert_eq!(
            after_wakeup.groups[0].entries[0]
                .active_run_command_id
                .as_deref(),
            Some("woken-run-77")
        );

        driver.close().await.unwrap();
    }

    #[tokio::test]
    async fn management_driver_delayed_projection_settlement_reconciles_quarantined_and_preserves_dirty_draft()
     {
        struct DelayedProjectionBackend {
            list_calls: std::sync::atomic::AtomicU32,
            saw_include_summary: Mutex<Vec<bool>>,
            draft: SubscriptionDraft,
        }

        impl ManagementBackend for DelayedProjectionBackend {
            fn list_provider_groups(
                &self,
                _req: ListSubscriptionProviderGroupsRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
                Box::pin(async {
                    Ok(api::SubscriptionProviderGroups {
                        node_id: "node-1".into(),
                        workspace_id: "ws-1".into(),
                        groups: vec![SubscriptionProviderGroup {
                            provider: "provider-a".into(),
                            label: "Provider A".into(),
                            plugin_available: true,
                            authorized: true,
                            subscription_count: 1,
                            route_ready: true,
                            ..Default::default()
                        }],
                        ..Default::default()
                    })
                })
            }
            fn list_subscriptions(
                &self,
                req: ListSubscriptionsRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
                self.saw_include_summary
                    .lock()
                    .unwrap()
                    .push(req.include_summary);
                let call = self
                    .list_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let draft_json = serde_json::to_vec(&self.draft).unwrap();
                // Call 0: initial group load (active run `run-q-2`, previous settled `run-q-1`).
                // Call 1: first RefreshSubscriptionStats — projection STILL LAGS (`run-q-1` only)!
                // Call 2+: projection catches up to `run-q-2` with 2 quarantined items!
                let (settled, q_count, active_id) = if !req.include_summary {
                    (None, None, Some("run-q-2".into()))
                } else if call <= 1 {
                    (
                        Some(SubscriptionLastRun {
                            command_id: "run-q-1".into(),
                            started_at_ms: 1000,
                            finished_at_ms: Some(1500),
                            state: "completed".into(),
                            published: 2,
                            failed: 0,
                            skipped: 0,
                            projection_quarantined: 0,
                            ..Default::default()
                        }),
                        Some(0),
                        Some("run-q-2".into()),
                    )
                } else {
                    // Use 3 strictly distinct quarantine values so any conflation/max() fails immediately!
                    (
                        Some(SubscriptionLastRun {
                            command_id: "run-q-2".into(),
                            started_at_ms: 2000,
                            finished_at_ms: Some(2800),
                            state: "completed".into(),
                            published: 4,
                            failed: 0,
                            skipped: 3,
                            skip_counts: vec![api::DiscoverySkip {
                                unit: Some(api::SkipUnit::Record.into()),
                                reason: Some(api::SkipReason::Quarantined.into()),
                                count: 3,
                                ..Default::default()
                            }],
                            projection_quarantined: 2,
                            ..Default::default()
                        }),
                        Some(5),
                        None,
                    )
                };
                Box::pin(async move {
                    Ok(api::SubscriptionEntries {
                        entries: vec![SubscriptionEntry {
                            key: SubscriptionKey {
                                workspace_id: "ws-1".into(),
                                item_id: "sub-quar".into(),
                                ..Default::default()
                            }
                            .into(),
                            draft_json,
                            revision: 5,
                            active_run_command_id: active_id,
                            last_settled_run: settled.into(),
                            settled_quarantine_count: q_count,
                            ..Default::default()
                        }],
                        next: String::new(),
                        ..Default::default()
                    })
                })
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
                Box::pin(async { Err(ConnectError::unimplemented("stub")) })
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
                // History ALREADY shows `run-q-2` finished on call 2 while `summary.last_settled_run`
                // STILL lags on `run-q-1`! The driver MUST keep polling until summary catches up!
                let call = self.list_calls.load(std::sync::atomic::Ordering::SeqCst);
                let runs = if call <= 1 {
                    vec![api::SubscriptionRun {
                        command_id: "run-q-1".into(),
                        started_at_ms: 1000,
                        finished_at_ms: Some(1500),
                        state: "completed".into(),
                        published: 2,
                        ..Default::default()
                    }]
                } else {
                    vec![api::SubscriptionRun {
                        command_id: "run-q-2".into(),
                        started_at_ms: 2000,
                        finished_at_ms: Some(2800),
                        state: "completed".into(),
                        published: 4,
                        skipped: 3,
                        skip_counts: vec![api::DiscoverySkip {
                            unit: Some(api::SkipUnit::Record.into()),
                            reason: Some(api::SkipReason::Quarantined.into()),
                            count: 3,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }]
                };
                Box::pin(async move {
                    Ok(api::SubscriptionHistory {
                        runs,
                        next: String::new(),
                        ..Default::default()
                    })
                })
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
            fn refresh_routes(
                &self,
                _req: RouteRefresh,
            ) -> BoxFuture<'_, Result<(), ConnectError>> {
                Box::pin(async { Ok(()) })
            }
            fn list_jobs(&self, _req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
                Box::pin(async { Ok(api::Jobs::default()) })
            }
            fn get_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                Box::pin(async { Err(ConnectError::not_found("stub")) })
            }
            fn pause_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                Box::pin(async { Err(ConnectError::unimplemented("stub")) })
            }
            fn resume_job(&self, _req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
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
                _req: JobKey,
            ) -> BoxFuture<
                '_,
                Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
            > {
                Box::pin(async { Err(ConnectError::not_found("stub")) })
            }
            fn get_status_digest(
                &self,
                _req: StatusDigestRequest,
            ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
                Box::pin(async { Ok(StatusDigest::default()) })
            }
            fn get_subscription_capabilities(
                &self,
                _req: SubscriptionCapabilitiesRequest,
            ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
                Box::pin(async { Ok(SubscriptionCapabilities::default()) })
            }
            fn lookup_remote(
                &self,
                _req: RemoteKey,
            ) -> BoxFuture<'_, Result<Record, ConnectError>> {
                Box::pin(async { Err(ConnectError::not_found("stub")) })
            }
            fn mutate(&self, _req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
                Box::pin(async { Err(ConnectError::unimplemented("stub")) })
            }
            fn list_records(&self, _req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
                Box::pin(async { Ok(Records::default()) })
            }
        }

        let base_draft = SubscriptionDraft {
            kind: SubscriptionKind::PublicIdentity,
            title: "Quarantined Creator".into(),
            external_id: ExternalId {
                namespace: "creator".into(),
                value: "q-creator".into(),
            },
            source_provider: "provider-a".into(),
            config: SubscriptionConfig {
                enabled: true,
                interval_secs: 3600,
                manual_only: false,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: "node-1".into(),
                parent_item_id: None,
                account_ref: None,
                initial_window: None,
            },
        };
        let backend = Arc::new(DelayedProjectionBackend {
            list_calls: std::sync::atomic::AtomicU32::new(0),
            saw_include_summary: Mutex::new(Vec::new()),
            draft: base_draft.clone(),
        });
        let driver =
            ManagementOpsDriver::start("node-1", "ws-1", backend.clone(), None, test_clock())
                .unwrap();
        let mut sub_updates = driver.subscription_updates();

        driver
            .dispatch_subscription(SubscriptionOpsIntent::LoadProviderGroups)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                if !item.unwrap().view.groups.is_empty() {
                    return;
                }
            }
        })
        .await
        .unwrap();
        driver
            .dispatch_subscription(SubscriptionOpsIntent::LoadGroupPage {
                provider_id: "provider-a".into(),
                reset: true,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                if item
                    .unwrap()
                    .view
                    .groups
                    .first()
                    .is_some_and(|g| !g.entries.is_empty())
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        // User edits subscription interval locally (dirty draft MUST survive delayed settlement!).
        let mut edited_draft = base_draft;
        edited_draft.config.interval_secs = 900;
        driver
            .dispatch_subscription(SubscriptionOpsIntent::EditSubscriptionDraft {
                subscription_id: "sub-quar".into(),
                draft: Box::new(edited_draft.clone()),
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                if item
                    .unwrap()
                    .view
                    .groups
                    .first()
                    .and_then(|g| g.entries.first())
                    .is_some_and(|r| r.draft_dirty)
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        // Trigger terminal settlement of `run-q-2` -> first refresh lags, follow-up catches up!
        driver
            .dispatch_subscription(SubscriptionOpsIntent::SyncLiveProgress {
                subscription_id: "sub-quar".into(),
                run_command_id: Some("run-q-2".into()),
                progress: None,
                settled: true,
            })
            .await
            .unwrap();

        let settled = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = sub_updates.next().await {
                let v = item.unwrap().view;
                if let Some(row) = v.groups.first().and_then(|g| g.entries.first())
                    && row
                        .last_settled_run
                        .as_ref()
                        .is_some_and(|r| r.command_id == "run-q-2")
                {
                    return v;
                }
            }
            panic!("delayed settlement did not reconcile run-q-2");
        })
        .await
        .unwrap();

        let row = &settled.groups[0].entries[0];
        let last = row.last_settled_run.as_ref().unwrap();
        assert_eq!(last.command_id, "run-q-2");
        assert_eq!(last.published, 4);
        assert_eq!(
            last.projection_quarantined, 2,
            "per-run projection_quarantined must stay strictly separate from discovery skips and subscription quarantine count"
        );
        assert_eq!(last.discovery_quarantined_skips, 3);
        assert_eq!(row.settled_quarantine_count, 5);
        assert_eq!(row.run_history[0].projection_quarantined, 2);
        assert_eq!(row.run_history[0].discovery_quarantined_skips, 3);
        assert_eq!(row.settlement_reconciliation_pending_run_id, None);
        assert!(!row.settlement_reconciliation_lagging);
        assert_eq!(row.active_run_command_id, None);
        // Dirty draft MUST remain 100% intact!
        assert!(row.draft_dirty);
        assert_eq!(row.draft.config.interval_secs, 900);
        // Every list_subscriptions call MUST have passed `include_summary: true`!
        {
            let flags = backend.saw_include_summary.lock().unwrap();
            assert!(
                flags.len() >= 3,
                "must retry when history has run-q-2 but summary still lags on run-q-1"
            );
            assert!(flags.iter().all(|&inc| inc));
        }

        driver.close().await.unwrap();
    }

    #[tokio::test]
    async fn management_driver_settlement_retry_exhaustion_never_falsely_settles_old_batch() {
        use crate::management_ops::{SubscriptionOps, SubscriptionOpsFact};
        use rust_state::{Effect, Store};

        // Deterministic verification that exhausting all follow-up attempts while
        // `summary.last_settled_run` STILL lags on batch A (even when `run_history` has batch B!)
        // NEVER emits `SubscriptionStatsSettled`, retains the pending target, and surfaces
        // `settlement_reconciliation_lagging == true` + `SettlementReconciliationLagging` fact!
        let mut store = Store::new(SubscriptionOps::new("node-1", "ws-1"));
        let lg = store.send(SubscriptionOpsIntent::LoadProviderGroups);
        let lg_tid = match &lg.step.effects[0] {
            Effect::Run { id, .. } => *id,
            _ => panic!("expected ListProviderGroups"),
        };
        let _ = store.receive(
            lg_tid,
            SubscriptionOpsReply::ProviderGroupsLoaded {
                node_id: Some("node-1".into()),
                groups: vec![ProviderGroupState {
                    provider_id: "provider-a".into(),
                    label: "Provider A".into(),
                    plugin_available: true,
                    authorized: true,
                    unavailable_reason: None,
                    total_subscription_count: 1,
                    supports_paid_sync: false,
                    provider_route_override: None,
                    route_ready: true,
                    route_unavailable_reason: None,
                    accounts: Vec::new(),
                    manifest_metadata: None,
                    entries: Vec::new(),
                    next_cursor: None,
                    has_more: false,
                    loading_page: false,
                }],
            },
        );
        let gp = store.send(SubscriptionOpsIntent::LoadGroupPage {
            provider_id: "provider-a".into(),
            reset: true,
        });
        let gp_tid = match &gp.step.effects[0] {
            Effect::Run { id, .. } => *id,
            _ => panic!("expected ListGroupSubscriptions"),
        };
        let batch_a = SettledRunSummary {
            command_id: "run-batch-a".into(),
            started_at_ms: 1000,
            finished_at_ms: Some(1500),
            state: "completed".into(),
            published: 1,
            failed: 0,
            skipped: 0,
            projection_quarantined: 0,
            discovery_quarantined_skips: 0,
            diagnostic_label: None,
        };
        let batch_b_history = SettledRunSummary {
            command_id: "run-batch-b".into(),
            started_at_ms: 2000,
            finished_at_ms: Some(2500),
            state: "completed".into(),
            published: 9,
            failed: 0,
            skipped: 4,
            projection_quarantined: 0,
            discovery_quarantined_skips: 4,
            diagnostic_label: None,
        };
        let draft = SubscriptionDraft {
            kind: SubscriptionKind::PublicIdentity,
            title: "Lagging Creator".into(),
            external_id: ExternalId {
                namespace: "creator".into(),
                value: "lag-1".into(),
            },
            source_provider: "provider-a".into(),
            config: SubscriptionConfig {
                enabled: true,
                interval_secs: 3600,
                manual_only: false,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: "node-1".into(),
                parent_item_id: None,
                account_ref: None,
                initial_window: None,
            },
        };
        let _ = store.receive(
            gp_tid,
            SubscriptionOpsReply::GroupPageLoaded {
                provider_id: "provider-a".into(),
                entries: vec![SubscriptionRowState {
                    subscription_id: "sub-lag".into(),
                    revision: 2,
                    draft,
                    draft_dirty: false,
                    draft_base_revision: None,
                    draft_conflict: false,
                    server_revision: Some(2),
                    next_check_at_ms: None,
                    next_run_at_ms: None,
                    blocked_reason: None,
                    effective_route: EffectiveRouteDisplay {
                        source: EffectiveRouteSource::SubscriptionConfig,
                        choice: Some(RouteChoiceValue::Direct),
                        ready: true,
                        unavailable_reason: None,
                    },
                    active_run_command_id: Some("run-batch-b".into()),
                    active_route_choice: Some(RouteChoiceValue::Direct),
                    live_progress: None,
                    run_now: None,
                    can_withdraw_pending: false,
                    can_cancel_active_job: true,
                    observation_key: None,
                    last_settled_run: Some(batch_a.clone()),
                    settled_quarantine_count: 0,
                    settlement_reconciliation_pending_run_id: None,
                    settlement_reconciliation_lagging: false,
                    run_history: vec![batch_a.clone()],
                }],
                next_cursor: None,
                append: false,
            },
        );

        // Settle batch B -> walk through EVERY bounded retry while summary ALWAYS lags on batch A
        // even though `run_history` already contains finished batch B!
        let mut cur_tid = store
            .send(SubscriptionOpsIntent::SyncLiveProgress {
                subscription_id: "sub-lag".into(),
                run_command_id: Some("run-batch-b".into()),
                progress: None,
                settled: true,
            })
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    id,
                    work: SubscriptionOpsWork::RefreshSubscriptionStats { .. },
                } => Some(*id),
                _ => None,
            })
            .expect("settlement must trigger initial RefreshSubscriptionStats");

        let mut saw_lagging_fact = false;
        for _ in 0..12 {
            let tr = store.receive(
                cur_tid,
                SubscriptionOpsReply::SubscriptionStatsRefreshed {
                    subscription_id: "sub-lag".into(),
                    revision: Some(2),
                    draft: None,
                    next_check_at_ms: None,
                    blocked_reason: None,
                    last_settled_run: Some(batch_a.clone()),
                    settled_quarantine_count: 0,
                    run_history: vec![batch_b_history.clone(), batch_a.clone()],
                    active_run_command_id: Some("run-batch-b".into()),
                },
            );
            assert!(
                !tr.step
                    .facts
                    .iter()
                    .any(|f| matches!(f, SubscriptionOpsFact::SubscriptionStatsSettled { .. })),
                "MUST NEVER emit SubscriptionStatsSettled while summary still lags on batch A!"
            );
            if tr.step.facts.iter().any(|f| {
                matches!(
                    f,
                    SubscriptionOpsFact::SettlementReconciliationLagging {
                        expected_run_command_id,
                        observed_settled_command_id,
                        ..
                    } if expected_run_command_id == "run-batch-b"
                        && observed_settled_command_id.as_deref() == Some("run-batch-a")
                )
            }) {
                saw_lagging_fact = true;
                let row = &tr.view.groups[0].entries[0];
                assert!(row.settlement_reconciliation_lagging);
                assert_eq!(
                    row.settlement_reconciliation_pending_run_id.as_deref(),
                    Some("run-batch-b")
                );
                assert_eq!(
                    row.last_settled_run.as_ref().map(|r| r.command_id.as_str()),
                    Some("run-batch-a")
                );
                break;
            }
            cur_tid = tr
                .step
                .effects
                .iter()
                .find_map(|e| match e {
                    Effect::Run {
                        id,
                        work: SubscriptionOpsWork::RefreshSubscriptionStats { .. },
                    } => Some(*id),
                    _ => None,
                })
                .expect("must keep retrying before exhaustion");
        }
        assert!(
            saw_lagging_fact,
            "retry exhaustion while summary lags must emit SettlementReconciliationLagging"
        );
    }

    #[tokio::test]
    async fn management_driver_first_expand_after_live_samples_loads_queued_targets_and_real_names()
    {
        let raw_backend = RichStubManagementBackend::new();
        let (frame_tx, frame_rx) = tokio::sync::mpsc::unbounded_channel();
        *raw_backend.live_frames.lock().unwrap() = Some(frame_rx);

        struct LiveExpandBackend {
            inner: RichStubManagementBackend,
            target_list_calls: std::sync::atomic::AtomicU32,
        }

        impl ManagementBackend for LiveExpandBackend {
            fn list_provider_groups(
                &self,
                req: ListSubscriptionProviderGroupsRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
                self.inner.list_provider_groups(req)
            }
            fn list_subscriptions(
                &self,
                req: ListSubscriptionsRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
                self.inner.list_subscriptions(req)
            }
            fn ensure_subscription(
                &self,
                req: EnsureSubscriptionRequest,
            ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
                self.inner.ensure_subscription(req)
            }
            fn update_subscription(
                &self,
                req: UpdateSubscriptionRequest,
            ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
                self.inner.update_subscription(req)
            }
            fn set_subscription_enabled(
                &self,
                req: SetSubscriptionEnabledRequest,
            ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
                self.inner.set_subscription_enabled(req)
            }
            fn run_subscription_now(
                &self,
                req: RunSubscriptionNowRequest,
            ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
                self.inner.run_subscription_now(req)
            }
            fn preview_paid_subscriptions(
                &self,
                req: PaidSubscriptionPreviewRequest,
            ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
                self.inner.preview_paid_subscriptions(req)
            }
            fn apply_paid_subscription_sync(
                &self,
                req: ApplyPaidSubscriptionSyncRequest,
            ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>> {
                self.inner.apply_paid_subscription_sync(req)
            }
            fn list_subscription_runs(
                &self,
                req: SubscriptionHistoryRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>> {
                self.inner.list_subscription_runs(req)
            }
            fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>> {
                self.inner.list_routes()
            }
            fn enable_route(&self, req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.enable_route(req)
            }
            fn put_route_pool(&self, req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.put_route_pool(req)
            }
            fn import_routes(&self, req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.import_routes(req)
            }
            fn subscribe_routes(
                &self,
                req: RouteSubscribe,
            ) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.subscribe_routes(req)
            }
            fn refresh_routes(&self, req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.refresh_routes(req)
            }
            fn list_jobs(&self, req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
                self.inner.list_jobs(req)
            }
            fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                self.inner.get_job(req)
            }
            fn pause_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                self.inner.pause_job(req)
            }
            fn resume_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                self.inner.resume_job(req)
            }
            fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                self.inner.cancel_job(req)
            }
            fn list_job_targets(
                &self,
                _req: ListJobTargetsRequest,
            ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>> {
                self.target_list_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async {
                    Ok(api::ListJobTargetsResponse {
                        targets: vec![
                            JobTarget {
                                target_key: "t-a".into(),
                                name: "Alpha Clip.mp4".into(),
                                directory: false,
                                phase: TaskPhase::SourceDownload.into(),
                                ..Default::default()
                            },
                            JobTarget {
                                target_key: "t-b".into(),
                                name: "Beta Image.jpg".into(),
                                directory: false,
                                phase: TaskPhase::SourceDownload.into(),
                                ..Default::default()
                            },
                            JobTarget {
                                target_key: "t-c".into(),
                                name: "Gamma Queued.mkv".into(),
                                directory: false,
                                phase: TaskPhase::Queued.into(),
                                ..Default::default()
                            },
                        ],
                        next_target_key: String::new(),
                        ..Default::default()
                    })
                })
            }
            fn list_job_results(
                &self,
                req: MappingPage,
            ) -> BoxFuture<'_, Result<JobResults, ConnectError>> {
                self.inner.list_job_results(req)
            }
            fn watch_job_progress(
                &self,
                req: JobKey,
            ) -> BoxFuture<
                '_,
                Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
            > {
                self.inner.watch_job_progress(req)
            }
            fn get_status_digest(
                &self,
                req: StatusDigestRequest,
            ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
                self.inner.get_status_digest(req)
            }
            fn get_subscription_capabilities(
                &self,
                req: SubscriptionCapabilitiesRequest,
            ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
                self.inner.get_subscription_capabilities(req)
            }
            fn lookup_remote(&self, req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
                self.inner.lookup_remote(req)
            }
            fn mutate(&self, req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
                self.inner.mutate(req)
            }
            fn list_records(&self, req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
                self.inner.list_records(req)
            }
        }

        let backend = Arc::new(LiveExpandBackend {
            inner: raw_backend,
            target_list_calls: std::sync::atomic::AtomicU32::new(0),
        });
        let driver =
            ManagementOpsDriver::start("node-1", "ws-1", backend.clone(), None, test_clock())
                .unwrap();
        let mut act_updates = driver.activity_updates();

        let obs_key = JobObservationKey {
            node_id: "node-1".into(),
            workspace_id: "ws-1".into(),
            namespace: "trove".into(),
            run_command_id: "run-live-expand".into(),
        };
        driver
            .dispatch_activity(ActivityIntent::AcquireObservation {
                key: obs_key,
                observer_id: "obs-expand".into(),
            })
            .await
            .unwrap();

        // Send live samples for A & B BEFORE first expand!
        frame_tx
            .send(JobProgress {
                command_id: "run-live-expand".into(),
                observation_status: ProgressObservationStatus::Live.into(),
                state: TaskState::Running.into(),
                phase: TaskPhase::SourceDownload.into(),
                attempt: Some(1),
                generation: 1,
                sequence: 1,
                observation_id: Some("obs-e1".into()),
                active_targets: vec![
                    api::ActiveTargetProgress {
                        target_key: "t-a".into(),
                        attempt: 1,
                        generation: 1,
                        sequence: 1,
                        observation_id: "obs-e1".into(),
                        rate_per_sec: Some(1200.0),
                        ..Default::default()
                    },
                    api::ActiveTargetProgress {
                        target_key: "t-b".into(),
                        attempt: 1,
                        generation: 1,
                        sequence: 1,
                        observation_id: "obs-e1".into(),
                        rate_per_sec: Some(2400.0),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = act_updates.next().await {
                if item
                    .unwrap()
                    .view
                    .jobs
                    .iter()
                    .any(|j| j.run_command_id == "run-live-expand" && j.targets.len() == 2)
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        // First expand -> MUST call list_job_targets, loading queued C + real names for A & B!
        driver
            .dispatch_activity(ActivityIntent::SetJobExpanded {
                run_command_id: "run-live-expand".into(),
                expanded: true,
            })
            .await
            .unwrap();
        let expanded = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = act_updates.next().await {
                let v = item.unwrap().view;
                if let Some(j) = v
                    .jobs
                    .iter()
                    .find(|j| j.run_command_id == "run-live-expand")
                    && j.targets.len() == 3
                {
                    return v;
                }
            }
            panic!("first expand did not load durable queued target C");
        })
        .await
        .unwrap();

        assert_eq!(
            backend
                .target_list_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        let j = expanded
            .jobs
            .iter()
            .find(|j| j.run_command_id == "run-live-expand")
            .unwrap();
        assert_eq!(j.targets["t-a"].name, "Alpha Clip.mp4");
        assert_eq!(j.targets["t-a"].rate_per_sec, Some(1200.0));
        assert_eq!(j.targets["t-b"].name, "Beta Image.jpg");
        assert_eq!(j.targets["t-b"].rate_per_sec, Some(2400.0));
        assert_eq!(j.targets["t-c"].name, "Gamma Queued.mkv");

        drop(frame_tx);
        driver.close().await.unwrap();
    }

    #[tokio::test]
    async fn management_driver_active_run_inactive_unobserved_eof_reconciles_and_uuid_job_cannot_pause()
     {
        let raw_backend = RichStubManagementBackend::new();
        let (frame_tx, frame_rx) = tokio::sync::mpsc::unbounded_channel();
        *raw_backend.live_frames.lock().unwrap() = Some(frame_rx);
        raw_backend.jobs.lock().unwrap().insert(
            "job-delegated-uuid".into(),
            Job {
                command_id: "job-delegated-uuid".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                state: "running".into(),
                can_pause: false,
                can_resume: false,
                revision: Some(1),
                attempt: Some(1),
                ..Default::default()
            },
        );

        let get_job_calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        struct CountingJobBackend {
            inner: RichStubManagementBackend,
            get_job_calls: Arc<std::sync::atomic::AtomicU32>,
        }
        impl ManagementBackend for CountingJobBackend {
            fn list_provider_groups(
                &self,
                req: ListSubscriptionProviderGroupsRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
                self.inner.list_provider_groups(req)
            }
            fn list_subscriptions(
                &self,
                req: ListSubscriptionsRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
                self.inner.list_subscriptions(req)
            }
            fn ensure_subscription(
                &self,
                req: EnsureSubscriptionRequest,
            ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
                self.inner.ensure_subscription(req)
            }
            fn update_subscription(
                &self,
                req: UpdateSubscriptionRequest,
            ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
                self.inner.update_subscription(req)
            }
            fn set_subscription_enabled(
                &self,
                req: SetSubscriptionEnabledRequest,
            ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
                self.inner.set_subscription_enabled(req)
            }
            fn run_subscription_now(
                &self,
                req: RunSubscriptionNowRequest,
            ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
                self.inner.run_subscription_now(req)
            }
            fn preview_paid_subscriptions(
                &self,
                req: PaidSubscriptionPreviewRequest,
            ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
                self.inner.preview_paid_subscriptions(req)
            }
            fn apply_paid_subscription_sync(
                &self,
                req: ApplyPaidSubscriptionSyncRequest,
            ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>> {
                self.inner.apply_paid_subscription_sync(req)
            }
            fn list_subscription_runs(
                &self,
                req: SubscriptionHistoryRequest,
            ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>> {
                self.inner.list_subscription_runs(req)
            }
            fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>> {
                self.inner.list_routes()
            }
            fn enable_route(&self, req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.enable_route(req)
            }
            fn put_route_pool(&self, req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.put_route_pool(req)
            }
            fn import_routes(&self, req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.import_routes(req)
            }
            fn subscribe_routes(
                &self,
                req: RouteSubscribe,
            ) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.subscribe_routes(req)
            }
            fn refresh_routes(&self, req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>> {
                self.inner.refresh_routes(req)
            }
            fn list_jobs(&self, _req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
                let jobs: Vec<Job> = self.inner.jobs.lock().unwrap().values().cloned().collect();
                Box::pin(async move {
                    Ok(api::Jobs {
                        jobs,
                        next: String::new(),
                        ..Default::default()
                    })
                })
            }
            fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                self.get_job_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.inner.get_job(req)
            }
            fn pause_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                self.inner.pause_job(req)
            }
            fn resume_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                self.inner.resume_job(req)
            }
            fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
                self.inner.cancel_job(req)
            }
            fn list_job_targets(
                &self,
                req: ListJobTargetsRequest,
            ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>> {
                self.inner.list_job_targets(req)
            }
            fn list_job_results(
                &self,
                req: MappingPage,
            ) -> BoxFuture<'_, Result<JobResults, ConnectError>> {
                self.inner.list_job_results(req)
            }
            fn watch_job_progress(
                &self,
                req: JobKey,
            ) -> BoxFuture<
                '_,
                Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
            > {
                self.inner.watch_job_progress(req)
            }
            fn get_status_digest(
                &self,
                req: StatusDigestRequest,
            ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
                self.inner.get_status_digest(req)
            }
            fn get_subscription_capabilities(
                &self,
                req: SubscriptionCapabilitiesRequest,
            ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
                self.inner.get_subscription_capabilities(req)
            }
            fn lookup_remote(&self, req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
                self.inner.lookup_remote(req)
            }
            fn mutate(&self, req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
                self.inner.mutate(req)
            }
            fn list_records(&self, req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
                self.inner.list_records(req)
            }
        }

        let backend = Arc::new(CountingJobBackend {
            inner: raw_backend,
            get_job_calls: get_job_calls.clone(),
        });
        let driver =
            ManagementOpsDriver::start("node-1", "ws-1", backend, None, test_clock()).unwrap();
        let mut act_updates = driver.activity_updates();

        // 1. Load jobs -> UUID-source non-restartable job MUST report `supports_pause = false, supports_resume = false`!
        driver
            .dispatch_activity(ActivityIntent::LoadJobs {
                status_filter: None,
                provider_filter: None,
                origin_filter: None,
                reset: true,
            })
            .await
            .unwrap();
        let loaded = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = act_updates.next().await {
                let v = item.unwrap().view;
                if v.jobs
                    .iter()
                    .any(|j| j.run_command_id == "job-delegated-uuid")
                {
                    return v;
                }
            }
            panic!("job-delegated-uuid never loaded");
        })
        .await
        .unwrap();
        let row0 = loaded
            .jobs
            .iter()
            .find(|j| j.run_command_id == "job-delegated-uuid")
            .unwrap();
        assert!(!row0.supports_pause);
        assert!(!row0.supports_resume);
        assert_eq!(row0.server_can_pause, Some(false));
        assert_eq!(row0.server_can_resume, Some(false));

        // 2. Attach watch & emit `InactiveUnobserved` while `durable_state == Running` then EOF!
        let key = JobObservationKey {
            node_id: "node-1".into(),
            workspace_id: "ws-1".into(),
            namespace: "trove".into(),
            run_command_id: "job-delegated-uuid".into(),
        };
        driver
            .dispatch_activity(ActivityIntent::AcquireObservation {
                key,
                observer_id: "obs-d03".into(),
            })
            .await
            .unwrap();

        frame_tx
            .send(JobProgress {
                command_id: "job-delegated-uuid".into(),
                observation_status: ProgressObservationStatus::InactiveUnobserved.into(),
                durable_state: Some(DurableJobState::Running.into()),
                attempt: Some(1),
                generation: 1,
                sequence: 1,
                observation_id: Some("obs-delegated-1".into()),
                ..Default::default()
            })
            .unwrap();
        drop(frame_tx);

        // Must NOT be marked completed! Must remain Running + stale AND call `get_job` to reconcile!
        let reconciled = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = act_updates.next().await {
                let v = item.unwrap().view;
                if let Some(j) = v
                    .jobs
                    .iter()
                    .find(|j| j.run_command_id == "job-delegated-uuid")
                    && j.progress.state == ObservedJobState::Running
                    && j.progress.observation_stale
                    && get_job_calls.load(std::sync::atomic::Ordering::SeqCst) >= 1
                {
                    return v;
                }
            }
            panic!(
                "active run InactiveUnobserved EOF did not preserve Running+stale and call get_job"
            );
        })
        .await
        .unwrap();
        let final_row = reconciled
            .jobs
            .iter()
            .find(|j| j.run_command_id == "job-delegated-uuid")
            .unwrap();
        assert_eq!(final_row.progress.state, ObservedJobState::Running);
        assert!(final_row.progress.observation_stale);
        assert!(
            !final_row.supports_pause,
            "server can_pause = false MUST remain false across live progress frames"
        );
        assert!(!final_row.supports_resume);

        driver.close().await.unwrap();
    }

    #[test]
    fn wire_job_to_row_enforces_uniform_pending_queued_targets_zero_and_retry_semantics() {
        // 1. Plain `pending` with `targets == 0` MUST keep `WaitingReason::None` and `has_more_targets == true`.
        let plain_pending = wire_job_to_row(
            "node-1",
            Job {
                command_id: "cmd-pending".into(),
                workspace_id: "ws-1".into(),
                provider_id: "prov-a".into(),
                state: "pending".into(),
                targets: 0,
                can_retry: true,
                replaced_by_command_id: None,
                ..Default::default()
            },
        );
        assert_eq!(plain_pending.progress.state, ObservedJobState::Pending);
        assert_eq!(plain_pending.progress.waiting_reason, WaitingReason::None);
        assert!(plain_pending.has_more_targets);
        assert!(plain_pending.supports_retry);

        // 2. Explicit `queued` marks `WaitingReason::Queued`.
        let explicit_queued = wire_job_to_row(
            "node-1",
            Job {
                command_id: "cmd-queued".into(),
                workspace_id: "ws-1".into(),
                provider_id: "prov-a".into(),
                state: "queued".into(),
                targets: 0,
                ..Default::default()
            },
        );
        assert_eq!(explicit_queued.progress.state, ObservedJobState::Pending);
        assert_eq!(
            explicit_queued.progress.waiting_reason,
            WaitingReason::Queued
        );
        assert!(explicit_queued.has_more_targets);

        // 3. Replaced job MUST NOT advertise retry even if `can_retry == true`.
        let replaced_failed = wire_job_to_row(
            "node-1",
            Job {
                command_id: "cmd-replaced".into(),
                workspace_id: "ws-1".into(),
                provider_id: "prov-a".into(),
                state: "failed".into(),
                can_retry: true,
                replaced_by_command_id: Some("cmd-replacement".into()),
                ..Default::default()
            },
        );
        assert!(!replaced_failed.supports_retry);
    }

    #[tokio::test]
    async fn execute_activity_work_filters_cross_workspace_jobs_and_rejects_foreign_durable_job() {
        let backend = StubManagementBackend {
            run_now_error: None,
            watch_opened_once: AtomicBool::new(false),
            watch_eof_tx: Mutex::new(None),
            list_jobs_reply: Mutex::new(vec![
                Job {
                    command_id: "cmd-ws1".into(),
                    workspace_id: "ws-1".into(),
                    state: "pending".into(),
                    ..Default::default()
                },
                Job {
                    command_id: "cmd-foreign".into(),
                    workspace_id: "ws-other".into(),
                    state: "running".into(),
                    ..Default::default()
                },
            ]),
        };
        let reply = execute_activity_work(
            &backend,
            None,
            None,
            ActivityWork::ListJobs {
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                status_filter: None,
                provider_filter: None,
                origin_filter: None,
                after: String::new(),
                limit: 32,
            },
        )
        .await;
        match reply {
            ActivityReply::JobsLoaded { jobs, .. } => {
                assert_eq!(jobs.len(), 1);
                assert_eq!(jobs[0].run_command_id, "cmd-ws1");
            }
            other => panic!("expected JobsLoaded, got {other:?}"),
        }
    }
}
