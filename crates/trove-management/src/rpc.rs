//! The typed service plugs into the host's existing authenticated Connect router.
//! The private Unix helper admits local callers only and owns no product workers.
use crate::{Error, Failure, Management, Result, api::*, integration_wire};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use std::{future::Future, path::Path, sync::Arc};
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;

pub const MAX_CONTROL_BYTES: usize = 1024 * 1024;
/// The host supplies its existing authenticated management authorization boundary.
/// This callback is mandatory when adding the service to a remote router.
pub type Authorizer =
    Arc<dyn Fn(&RequestContext) -> std::result::Result<(), ConnectError> + Send + Sync>;
pub struct Rpc {
    management: Arc<Management>,
    authorize: Authorizer,
    local_admin: bool,
}
impl Rpc {
    pub fn new(management: Arc<Management>, authorize: Authorizer) -> Self {
        Self {
            management,
            authorize,
            local_admin: false,
        }
    }
    // Only serve_local installs this authority. Headers and Authorizer success
    // cannot turn a Library-authenticated router into a local administrator.
    fn local_admin(management: Arc<Management>, authorize: Authorizer) -> Self {
        Self {
            management,
            authorize,
            local_admin: true,
        }
    }
    async fn finish<T>(
        &self,
        operation: &'static str,
        future: impl Future<Output = Result<T>>,
    ) -> ServiceResult<T> {
        async move {
            future
                .await
                .map(Response::new)
                .map_err(|e| Failure::record(e, operation).connect_error())
        }
        .with_subscriber(self.management.dispatch())
        .await
    }
}
macro_rules! unary {
    ($method:ident, $request:ty, $response:ty, $body:expr) => {
        async fn $method<'a>(
            &'a self,
            context: RequestContext,
            request: ServiceRequest<'_, $request>,
        ) -> ServiceResult<impl Encodable<$response> + Send + use<'a>> {
            (self.authorize)(&context)?;
            self.finish(
                stringify!($method),
                ($body)(self.management.clone(), request.to_owned_message()),
            )
            .await
        }
    };
}
macro_rules! local_admin_unary {
    ($method:ident, $request:ty, $response:ty, $body:expr) => {
        async fn $method<'a>(
            &'a self,
            context: RequestContext,
            request: ServiceRequest<'_, $request>,
        ) -> ServiceResult<impl Encodable<$response> + Send + use<'a>> {
            (self.authorize)(&context)?;
            if !self.local_admin {
                return Err(ConnectError::permission_denied(
                    "trusted local administration required",
                ));
            }
            self.finish(
                stringify!($method),
                ($body)(self.management.clone(), request.to_owned_message()),
            )
            .await
        }
    };
}
// External commands enter the same authenticated service and original owner.
macro_rules! external_unary {
    ($method:ident, $request:ty, $response:ty, $convert:expr) => {
        external_unary!($method, $request, $response, $convert, |error: Failure| {
            error.connect_error()
        });
    };
    ($method:ident, $request:ty, $response:ty, $convert:expr, $error:expr) => {
        async fn $method<'a>(
            &'a self,
            context: RequestContext,
            request: ServiceRequest<'_, $request>,
        ) -> ServiceResult<impl Encodable<$response> + Send + use<'a>> {
            (self.authorize)(&context)?;
            let input = ($convert)(request.to_owned_message())
                .map_err(|error| Failure::record(error, "external_input").connect_error())?;
            self.management
                .$method(input)
                .with_subscriber(self.management.dispatch())
                .await
                .map(|result| Response::new(<$response>::from(result)))
                .map_err($error)
        }
    };
}
impl ManagementService for Rpc {
    unary!(
        ensure_subscription,
        EnsureSubscriptionRequest,
        SubscriptionEntry,
        |m: Arc<Management>, r| async move { m.ensure_subscription(r).await }
    );
    unary!(
        update_subscription,
        UpdateSubscriptionRequest,
        SubscriptionEntry,
        |m: Arc<Management>, r| async move { m.update_subscription(r).await }
    );
    unary!(
        get_subscription,
        SubscriptionKey,
        SubscriptionEntry,
        |m: Arc<Management>, r| async move { m.get_subscription(r).await }
    );
    unary!(
        list_subscriptions,
        ListSubscriptionsRequest,
        SubscriptionEntries,
        |m: Arc<Management>, r| async move { m.list_subscriptions(r).await }
    );
    unary!(
        put_subscription_backfill,
        PutSubscriptionBackfillRequest,
        SubscriptionEntry,
        |m: Arc<Management>, r| async move { m.put_subscription_backfill(r).await }
    );
    unary!(
        seed_subscription_runtime,
        SeedSubscriptionRuntimeRequest,
        SubscriptionEntry,
        |m: Arc<Management>, r| async move { m.seed_subscription_runtime(r).await }
    );
    unary!(
        list_subscription_runs,
        SubscriptionHistoryRequest,
        SubscriptionHistory,
        |m: Arc<Management>, r| async move { m.list_subscription_runs(r).await }
    );
    external_unary!(
        query_page_metadata,
        PageMetadataQuery,
        PageMetadataReceipt,
        |r: PageMetadataQuery| r.try_into(),
        crate::query::page_metadata_connect_error
    );
    external_unary!(
        cancel_page_metadata_query,
        PageMetadataQueryId,
        PageMetadataReceipt,
        |r: PageMetadataQueryId| crate::query::page_metadata_command_id(r),
        crate::query::page_metadata_connect_error
    );
    external_unary!(
        resolve_account,
        AccountResolve,
        AccountQueryReceipt,
        |r: AccountResolve| r.try_into()
    );
    external_unary!(
        cancel_account_query,
        AccountQueryId,
        AccountQueryReceipt,
        |r: AccountQueryId| crate::query::command_id(r)
    );
    local_admin_unary!(
        get_browser_watch_live_status,
        Empty,
        BrowserWatchLiveStatus,
        |m: Arc<Management>, _: Empty| async move { Ok(m.browser_watch_live_status()) }
    );
    local_admin_unary!(
        put_browser_watch_binding,
        PutBrowserWatchBindingRequest,
        BrowserWatchBindingRecord,
        |m: Arc<Management>, r: PutBrowserWatchBindingRequest| async move {
            let binding = r
                .binding
                .into_option()
                .ok_or(Error::Invalid("browser watch binding required"))?
                .try_into()?;
            Ok::<BrowserWatchBindingRecord, Error>(
                m.put_browser_watch_binding(binding, r.expected_revision)
                    .await?
                    .into(),
            )
        }
    );
    local_admin_unary!(
        list_browser_watch_bindings,
        Empty,
        BrowserWatchBindings,
        |m: Arc<Management>, _: Empty| async move {
            Ok(BrowserWatchBindings {
                bindings: m
                    .store
                    .list_browser_watch_bindings()
                    .await?
                    .into_iter()
                    .map(Into::into)
                    .collect(),
                ..Default::default()
            })
        }
    );
    local_admin_unary!(
        issue_private_grant,
        PrivateAccountInput,
        PrivateAccountOutput,
        |m: Arc<Management>, r: PrivateAccountInput| async move {
            let grant = m
                .store
                .issue_private_grant(crate::account_private::decode(&r.private_json)?)
                .await?;
            Ok(PrivateAccountOutput {
                private_json: crate::account_private::encode(&grant)?,
                ..Default::default()
            })
        }
    );
    local_admin_unary!(
        accept_private_binding,
        PrivateAccountInput,
        PrivateAccountOutput,
        |m: Arc<Management>, r: PrivateAccountInput| async move {
            let receipt = m
                .store
                .accept_private_binding(crate::account_private::decode(&r.private_json)?)
                .await?;
            Ok(PrivateAccountOutput {
                private_json: crate::account_private::encode(&receipt)?,
                ..Default::default()
            })
        }
    );
    local_admin_unary!(
        revoke_private_grant,
        PrivateGrantKey,
        Empty,
        |m: Arc<Management>, r: PrivateGrantKey| async move {
            m.store.revoke_private_grant(&r.grant_id).await?;
            Ok(Empty::default())
        }
    );
    external_unary!(
        inspect_session,
        SessionInspect,
        SessionReceipt,
        |r: SessionInspect| r.try_into()
    );
    external_unary!(cancel_session, SessionId, SessionReceipt, |r: SessionId| {
        crate::session::wire::command_id(r)
    });
    external_unary!(
        select_operation,
        ExternalSelect,
        ExternalReceipt,
        |r: ExternalSelect| r.try_into()
    );
    external_unary!(
        quote_operation,
        ExternalQuote,
        ExternalReceipt,
        |r: ExternalQuote| r.try_into()
    );
    external_unary!(
        confirm_operation,
        ExternalConfirm,
        ExternalReceipt,
        |r: ExternalConfirm| r.try_into()
    );
    external_unary!(
        dispatch_operation,
        ExternalDispatch,
        ExternalReceipt,
        |r: ExternalDispatch| r.try_into()
    );
    external_unary!(
        get_operation,
        ExternalId,
        ExternalReceipt,
        |r: ExternalId| crate::external::wire::operation_id(r)
    );
    external_unary!(
        list_operations,
        ExternalPage,
        ExternalOperations,
        |r: ExternalPage| r.try_into()
    );
    external_unary!(
        cancel_operation,
        ExternalCancel,
        ExternalReceipt,
        |r: ExternalCancel| r.try_into()
    );
    external_unary!(
        inspect_operation,
        ExternalInspect,
        ExternalReceipt,
        |r: ExternalInspect| r.try_into()
    );
    external_unary!(
        publish_operation,
        ExternalPublish,
        ExternalReceipt,
        |r: ExternalPublish| r.try_into()
    );
    unary!(
        get_scan,
        ScanId,
        ScanReceipt,
        |m: Arc<Management>, r: ScanId| async move {
            ScanReceipt::try_from(m.get_scan(integration_wire::id(&r.command_id)?).await?)
        }
    );
    unary!(
        get_scan_publication,
        ScanPublicationQuery,
        ScanPublication,
        |m: Arc<Management>, r: ScanPublicationQuery| async move {
            ScanPublication::try_from(
                m.get_scan_publication(
                    integration_wire::id(&r.command_id)?,
                    r.record_ordinal,
                    r.targets.into_option().map(TryInto::try_into).transpose()?,
                )
                .await?,
            )
        }
    );
    unary!(
        list_scans,
        ScanPage,
        Scans,
        |m: Arc<Management>, r: ScanPage| async move {
            let rows = m
                .store
                .scans(
                    integration_wire::id(&r.scope_id)?,
                    r.after.as_deref().map(integration_wire::id).transpose()?,
                    crate::scan::wire::limit(r.limit)?,
                )
                .await?;
            Ok(Scans {
                scans: rows
                    .into_iter()
                    .map(TryInto::try_into)
                    .collect::<Result<_>>()?,
                ..Default::default()
            })
        }
    );
    unary!(
        get_checkpoint,
        ScanCheckpointKey,
        ScanCheckpoint,
        |m: Arc<Management>, r: ScanCheckpointKey| async move {
            Ok(ScanCheckpoint::from(
                m.store
                    .checkpoint(integration_wire::id(&r.scope_id)?)
                    .await?,
            ))
        }
    );
    unary!(
        read_checkpoint_entries,
        ScanCheckpointRead,
        ScanStateResult,
        |m: Arc<Management>, r: ScanCheckpointRead| async move {
            let head = r
                .head
                .into_option()
                .ok_or(Error::Invalid("head"))?
                .try_into()?;
            let read = r
                .read
                .into_option()
                .ok_or(Error::Invalid("state read"))?
                .try_into()?;
            ScanStateResult::try_from(m.store.checkpoint_entries(head, read).await?)
        }
    );
    unary!(
        list_source_objects,
        ScanSourceObjectPage,
        ScanSourceObjects,
        |m: Arc<Management>, r: ScanSourceObjectPage| async move {
            let rows = m
                .store
                .source_objects(
                    integration_wire::id(&r.source_id)?,
                    &r.publication_scope,
                    &r.after,
                    crate::scan::wire::limit(r.limit)?,
                )
                .await?;
            Ok(ScanSourceObjects {
                objects: rows.into_iter().map(Into::into).collect(),
                ..Default::default()
            })
        }
    );
    async fn prepare_scan<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ScanPrepare>,
    ) -> ServiceResult<impl Encodable<ScanReceipt> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let execution = self
            .finish("prepare_scan", async {
                let (request, call) = crate::scan::wire::prepare(request)?;
                self.management.prepare_scan(request, call).await
            })
            .await?
            .body;
        let scan = execution.wait().await.map_err(|e| e.connect_error())?;
        self.finish("prepare_scan_result", async { ScanReceipt::try_from(scan) })
            .await
    }
    async fn commit_scan<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ScanCommit>,
    ) -> ServiceResult<impl Encodable<ScanReceipt> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let execution = self
            .finish("commit_scan", async {
                let id = integration_wire::id(&request.command_id)?;
                let call = request
                    .call
                    .into_option()
                    .ok_or(Error::Invalid("scan call"))?
                    .try_into()?;
                self.management.commit_scan(id, call).await
            })
            .await?
            .body;
        let scan = execution.wait().await.map_err(|e| e.connect_error())?;
        self.finish("commit_scan_result", async { ScanReceipt::try_from(scan) })
            .await
    }
    async fn archive_scan<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ScanId>,
    ) -> ServiceResult<impl Encodable<ScanReceipt> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let execution = self
            .finish("archive_scan", async {
                self.management
                    .archive_scan(integration_wire::id(&request.command_id)?)
                    .await
            })
            .await?
            .body;
        let scan = execution.wait().await.map_err(|e| e.connect_error())?;
        self.finish("archive_scan_result", async { ScanReceipt::try_from(scan) })
            .await
    }
    async fn wait_scan<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ScanId>,
    ) -> ServiceResult<impl Encodable<ScanReceipt> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let id = integration_wire::id(&request.to_owned_message().command_id)
            .map_err(|e| Failure::record(e, "wait_scan").connect_error())?;
        let scan = self
            .management
            .wait_scan(id)
            .with_subscriber(self.management.dispatch())
            .await
            .map_err(|e| e.connect_error())?;
        self.finish("wait_scan_result", async { ScanReceipt::try_from(scan) })
            .await
    }
    async fn cancel_scan<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ScanId>,
    ) -> ServiceResult<impl Encodable<ScanReceipt> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let id = integration_wire::id(&request.to_owned_message().command_id)
            .map_err(|e| Failure::record(e, "cancel_scan").connect_error())?;
        let scan = self
            .management
            .cancel_scan(id)
            .with_subscriber(self.management.dispatch())
            .await
            .map_err(|e| e.connect_error())?;
        self.finish("cancel_scan_result", async { ScanReceipt::try_from(scan) })
            .await
    }
    unary!(
        lookup_remote,
        RemoteKey,
        Record,
        |m: Arc<Management>, r| async move { m.store.lookup_remote(r).await }
    );
    unary!(
        mutate,
        Mutation,
        Receipt,
        |m: Arc<Management>, r| async move { m.store.mutate(r).await }
    );
    unary!(get, Key, Record, |m: Arc<Management>, r| async move {
        m.store.get(r).await
    });
    unary!(list, Page, Records, |m: Arc<Management>, r| async move {
        m.store.list(r).await
    });
    unary!(
        read_changes,
        ChangesRequest,
        Changes,
        |m: Arc<Management>, r| async move { m.store.changes(r).await }
    );
    unary!(
        put_credential,
        CredentialWrite,
        CredentialStatus,
        |m: Arc<Management>, r: CredentialWrite| async move {
            m.store
                .put_credential(
                    &r.account_id,
                    r.expected_revision,
                    r.context_json,
                    &r.command_id,
                )
                .await
        }
    );
    unary!(
        resolve_credential,
        CredentialWrite,
        CredentialStatus,
        |m: Arc<Management>, r: CredentialWrite| async move {
            m.store
                .resolve_credential(
                    &r.account_id,
                    r.expected_revision,
                    r.context_json,
                    &r.command_id,
                )
                .await
        }
    );
    unary!(
        restore_credential,
        CredentialWrite,
        CredentialStatus,
        |m: Arc<Management>, r: CredentialWrite| async move {
            m.store
                .restore_credential(
                    &r.account_id,
                    r.expected_revision,
                    r.context_json,
                    &r.command_id,
                )
                .await
        }
    );
    unary!(
        refresh_browser_credential,
        RefreshBrowserCredentialRequest,
        CredentialStatus,
        |m: Arc<Management>, r: RefreshBrowserCredentialRequest| async move {
            m.refresh_browser_credential(r).await
        }
    );
    unary!(
        prepare_browser_credential,
        AccountKey,
        BrowserCredentialBinding,
        |m: Arc<Management>, r: AccountKey| async move {
            m.prepare_browser_credential(&r.account_id).await
        }
    );
    unary!(
        delete_credential,
        CredentialDelete,
        CredentialStatus,
        |m: Arc<Management>, r: CredentialDelete| async move {
            m.store
                .delete_credential(&r.account_id, r.expected_revision, &r.command_id)
                .await
        }
    );
    unary!(
        credential_state,
        AccountKey,
        CredentialStatus,
        |m: Arc<Management>, r: AccountKey| async move { m.store.credential_state(&r.account_id).await }
    );
    unary!(
        submit_job,
        Submit,
        Job,
        |m: Arc<Management>, r| async move { m.submit(r).await }
    );
    async fn start_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, Start>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let admission_receipt = request
            .return_on_admission
            .then(|| request.command_id.clone());
        let execution = self
            .finish("start_job", self.management.start(request))
            .await?
            .body;
        if let Some(command) = admission_receipt {
            return self
                .finish("start_job", self.management.job(&command))
                .await;
        }
        execution
            .wait()
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    unary!(
        pause_job,
        JobKey,
        Job,
        |m: Arc<Management>, r: JobKey| async move { m.pause(&r.command_id).await }
    );
    async fn wait_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        self.management
            .wait(&request.to_owned_message().command_id)
            .with_subscriber(self.management.dispatch())
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    async fn cancel_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        self.management
            .cancel(&request.to_owned_message().command_id)
            .with_subscriber(self.management.dispatch())
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    unary!(
        get_job,
        JobKey,
        Job,
        |m: Arc<Management>, r: JobKey| async move { m.job(&r.command_id).await }
    );
    unary!(
        get_job_progress,
        JobKey,
        JobProgress,
        |m: Arc<Management>, r: JobKey| async move { m.progress(&r.command_id).await }
    );
    async fn watch_job_progress(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<connectrpc::ServiceStream<impl Encodable<JobProgress> + Send + use<>>> {
        (self.authorize)(&context)?;
        let key = request.to_owned_message();
        let stream = self
            .finish("watch_job_progress", async {
                if let Some(workspace_id) = key.workspace_id {
                    let space = weft_storage::items::ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id,
                    };
                    self.management
                        .watch_workspace_progress(&key.command_id, &space)
                        .await
                } else {
                    self.management.watch_progress(&key.command_id).await
                }
            })
            .await?
            .body;
        Response::stream_ok(futures::stream::unfold(stream, |mut stream| async move {
            let value = stream.message().await?;
            Some((Ok(value), stream))
        }))
    }
    unary!(
        list_jobs,
        JobPage,
        Jobs,
        |m: Arc<Management>, r| async move { m.jobs(r).await }
    );
    unary!(
        list_mappings,
        MappingPage,
        Mappings,
        |m: Arc<Management>, r| async move { m.mappings(r).await }
    );
    unary!(
        resolve_local_source,
        ResolveLocal,
        Receipt,
        |m: Arc<Management>, r| async move { m.resolve_local_source(r).await }
    );
    unary!(
        register_plugin,
        PluginRegistration,
        Plugin,
        |m: Arc<Management>, r: PluginRegistration| async move {
            if !Path::new(&r.executable).is_absolute() {
                return Err(Error::Invalid("absolute executable path required"));
            }
            if r.env.iter().any(|(key, value)| {
                key.is_empty() || key.contains(['=', '\0']) || value.contains('\0')
            }) {
                return Err(Error::Invalid("invalid plugin environment"));
            }
            let declaration = if r.browser_credentials_json.is_empty() {
                None
            } else {
                Some(trove_browser_contract::rules::Declaration::parse(
                    &r.browser_credentials_json,
                )?)
            };
            let mut registration =
                weft_plugin_host::Registration::executable(r.plugin_id, r.artifact, r.executable);
            if let weft_plugin_host::Endpoint::Executable(executable) = &mut registration.endpoint {
                executable.env = r
                    .env
                    .into_iter()
                    .map(|(key, value)| (key.into(), value.into()))
                    .collect();
            }
            m.register(registration, declaration).await
        }
    );
    unary!(
        remove_plugin,
        PluginKey,
        Empty,
        |m: Arc<Management>, r: PluginKey| async move {
            m.remove_plugin(&r.plugin_id).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        list_plugins,
        Empty,
        Plugins,
        |m: Arc<Management>, _: Empty| async move { Ok(m.plugins().await) }
    );
    unary!(
        list_routes,
        Empty,
        RouteList,
        |m: Arc<Management>, _: Empty| async move { m.routes().await }
    );
    unary!(
        enable_route,
        RouteEnable,
        Empty,
        |m: Arc<Management>, r| async move {
            m.enable_route(r).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        put_route_pool,
        RoutePool,
        Empty,
        |m: Arc<Management>, r| async move {
            m.put_route_pool(r).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        import_routes,
        RouteImport,
        Empty,
        |m: Arc<Management>, r| async move {
            m.import_routes(r).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        get_status_digest,
        StatusDigestRequest,
        StatusDigest,
        |m: Arc<Management>, r| async move { m.status_digest(r).await }
    );
    unary!(
        query_logs,
        QueryLogsRequest,
        LogPage,
        |m: Arc<Management>, r| async move { m.query_logs(r).await }
    );
    async fn tail_logs(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, TailLogsRequest>,
    ) -> ServiceResult<connectrpc::ServiceStream<impl Encodable<HostLogEntry> + Send + use<>>> {
        use futures::TryStreamExt;
        (self.authorize)(&context)?;
        let stream = self
            .finish(
                "tail_logs",
                self.management.tail_logs(request.to_owned_message()),
            )
            .await?
            .body;
        let dispatch = self.management.dispatch();
        Response::stream_ok(stream.map_err(move |error| {
            tracing::dispatcher::with_default(&dispatch, || {
                Failure::record(error, "tail_logs").connect_error()
            })
        }))
    }
    unary!(
        set_log_filter,
        LogFilter,
        LogStatus,
        |m: Arc<Management>, r| async move { m.set_log_filter(r) }
    );
    unary!(
        get_log_status,
        Empty,
        LogStatus,
        |m: Arc<Management>, _: Empty| async move { Ok(m.log_status()) }
    );
}

pub type UnixClient = ManagementServiceClient<connectrpc::client::SharedHttp2Connection>;
pub async fn connect(path: impl AsRef<Path>) -> std::result::Result<UnixClient, ConnectError> {
    let uri = "http://trove.management"
        .parse()
        .expect("constant authority");
    let connection =
        connectrpc::client::Http2Connection::connect_unix(path.as_ref().to_path_buf(), uri).await?;
    Ok(ManagementServiceClient::new(
        connection.shared(16),
        connectrpc::client::ClientConfig::new(
            "http://trove.management"
                .parse()
                .expect("constant authority"),
        )
        .with_default_max_message_size(MAX_CONTROL_BYTES * 2)
        .with_default_element_memory_limit(MAX_CONTROL_BYTES * 4),
    ))
}

/// Serve a caller-owned listener in a private directory. host must join this
/// transport and `Management::close` before closing shared services or logging.
pub async fn serve_local(
    management: Arc<Management>,
    listener: tokio::net::UnixListener,
    stop: CancellationToken,
) -> std::io::Result<()> {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        service::TowerToHyperService,
    };
    let rpc = Rpc::local_admin(
        management,
        Arc::new(|context| {
            if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some()
            {
                Err(ConnectError::permission_denied("local management endpoint"))
            } else {
                Ok(())
            }
        }),
    );
    let service =
        connectrpc::ConnectRpcService::new(Arc::new(rpc).register(connectrpc::Router::new()))
            .with_limits(
                connectrpc::Limits::default()
                    .with_max_request_body_size(MAX_CONTROL_BYTES)
                    .with_max_message_size(MAX_CONTROL_BYTES * 2)
                    .with_element_memory_limit(MAX_CONTROL_BYTES * 4),
            );
    let mut connections = tokio::task::JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next() => {},
            accepted = listener.accept(), if connections.len() < 8 => {
                let (stream, _) = match accepted { Ok(v) => v, Err(e) => break Err(e) };
                let service = service.clone(); let stop = stop.clone();
                connections.spawn(async move {
                    let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                    builder.max_concurrent_streams(16);
                    let connection = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
                    tokio::pin!(connection);
                    tokio::select! { _ = &mut connection => {}, _ = stop.cancelled() => {} }
                });
            }
        }
    };
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    result
}
