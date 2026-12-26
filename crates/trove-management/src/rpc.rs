//! The typed service plugs into the host's existing authenticated Connect router.
//! The private Unix helper admits local callers only and owns no product workers.
mod media;
mod media_feed;

use crate::{Error, Failure, Management, Result, api::*, recently_deleted::TrashScope};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use std::{future::Future, path::Path, sync::Arc};
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;

pub const MEDIA_FEED_MAX_BYTES: usize = 16 * 1024;
pub const MAX_CONTROL_BYTES: usize = 1024 * 1024;
/// The host supplies its existing authenticated management authorization boundary.
/// This callback is mandatory when adding the service to a remote router.
pub type Authorizer =
    Arc<dyn Fn(&RequestContext) -> std::result::Result<(), ConnectError> + Send + Sync>;
pub struct Rpc {
    management: Arc<Management>,
    authorize: Authorizer,
    local_admin: bool,
    allow_lock_override: bool,
    trash_scope: Option<TrashScope>,
    workspace_scope: Option<String>,
    media_imports: Option<media::NasImports>,
}
impl Rpc {
    pub fn new(management: Arc<Management>, authorize: Authorizer) -> Self {
        Self {
            management,
            authorize,
            local_admin: false,
            allow_lock_override: false,
            trash_scope: None,
            workspace_scope: None,
            media_imports: None,
        }
    }
    pub fn with_trash_scope(mut self, scope: TrashScope) -> Self {
        self.trash_scope = Some(scope);
        self
    }
    /// Scope this [`Rpc`] instance to a single authorized Library workspace.
    /// Callers on this router can only list, inspect, watch, or control jobs,
    /// targets, results, mappings, status digests, subscriptions, runs,
    /// provider groups, and paid-sync operations belonging to `workspace_id`.
    pub fn with_workspace_scope(mut self, workspace_id: impl Into<String>) -> Self {
        self.workspace_scope = Some(workspace_id.into());
        self
    }
    /// Explicitly authorize remote callers on this [`Rpc`] instance to use
    /// catalog lock-override controls (`force_locked` / `unlock_fields`) on
    /// `PatchCatalogMetadata`. Defaults to `false` for remote routers and
    /// `true` for trusted local UDS administration (`serve_local`).
    pub fn with_lock_override_allowed(mut self, allowed: bool) -> Self {
        self.allow_lock_override = allowed;
        self
    }
    // Only serve_local installs this authority. Headers and Authorizer success
    // cannot turn a Library-authenticated router into a local administrator.
    fn local_admin(management: Arc<Management>, authorize: Authorizer) -> Self {
        Self {
            management,
            authorize,
            local_admin: true,
            allow_lock_override: true,
            trash_scope: None,
            workspace_scope: None,
            media_imports: None,
        }
    }

    fn bound_workspace(&self) -> Option<&str> {
        if self.local_admin {
            return None;
        }
        self.workspace_scope
            .as_deref()
            .or_else(|| self.trash_scope.as_ref().map(TrashScope::workspace_id))
    }

    fn resolve_workspace_filter(
        &self,
        requested: Option<&str>,
    ) -> std::result::Result<Option<String>, ConnectError> {
        let requested = requested.filter(|value| !value.is_empty());
        match (self.bound_workspace(), requested) {
            (Some(bound), Some(req)) if !bound.is_empty() && req == bound => {
                Ok(Some(bound.to_owned()))
            }
            (Some(_), Some(_)) => Err(ConnectError::permission_denied("workspace scope mismatch")),
            (Some(bound), None) if !bound.is_empty() => Ok(Some(bound.to_owned())),
            (Some(_), None) => Err(ConnectError::permission_denied("workspace scope required")),
            (None, Some(req)) => Ok(Some(req.to_owned())),
            (None, None) => Ok(None),
        }
    }

    fn require_workspace(&self, workspace: &str) -> std::result::Result<(), ConnectError> {
        if let Some(bound) = self.bound_workspace() {
            if bound.is_empty() {
                return Err(ConnectError::permission_denied("workspace scope required"));
            }
            if workspace.is_empty() {
                return Err(ConnectError::invalid_argument("workspace_id required"));
            }
            if workspace != bound {
                return Err(ConnectError::permission_denied("workspace scope mismatch"));
            }
        }
        Ok(())
    }

    fn effective_workspace_scope(&self) -> std::result::Result<Option<TrashScope>, ConnectError> {
        if self.local_admin {
            return Ok(None);
        }
        if let (Some(workspace), Some(trash)) = (&self.workspace_scope, &self.trash_scope)
            && trash.workspace_id() != workspace
        {
            return Err(ConnectError::permission_denied("workspace scope mismatch"));
        }
        if let Some(scope) = &self.trash_scope {
            return Ok(Some(scope.clone()));
        }
        if let Some(workspace) = &self.workspace_scope {
            if workspace.is_empty() {
                return Err(ConnectError::permission_denied("workspace scope required"));
            }
            return TrashScope::library_owner(workspace)
                .map(Some)
                .map_err(|_| ConnectError::permission_denied("workspace scope required"));
        }
        Ok(None)
    }

    fn require_subscription_run_authority(
        &self,
        context: &RequestContext,
        workspace: &str,
    ) -> std::result::Result<(), ConnectError> {
        (self.authorize)(context)?;
        if self.local_admin {
            TrashScope::library_owner(workspace)
                .map_err(|_| ConnectError::invalid_argument("invalid library workspace"))?;
            return Ok(());
        }
        if let Some(bound) = self.bound_workspace()
            && !bound.is_empty()
            && !workspace.is_empty()
            && workspace == bound
        {
            return Ok(());
        }
        Err(ConnectError::permission_denied(
            "library authority required",
        ))
    }

    fn trash_scope(
        &self,
        context: &RequestContext,
        workspace: &str,
    ) -> std::result::Result<TrashScope, ConnectError> {
        (self.authorize)(context)?;
        if self.local_admin {
            return TrashScope::library_owner(workspace)
                .map_err(|_| ConnectError::invalid_argument("invalid library workspace"));
        }
        self.trash_scope
            .as_ref()
            .filter(|scope| scope.require(workspace).is_ok())
            .cloned()
            .ok_or_else(|| ConnectError::permission_denied("library authority required"))
    }

    /// Derive the effective workspace scope from trusted server-side authority:
    /// - `serve_local` (`local_admin`) may omit or explicitly supply a workspace.
    /// - A workspace-bound router (`workspace_scope` or `trash_scope`) ALWAYS enforces
    ///   its bound workspace and rejects any conflicting request `workspace_id`.
    /// - An unbound non-local router rejects privileged bulk/retry RPCs when
    ///   `require_authority` is set, preventing unscoped remote escapes.
    fn authorized_workspace(
        &self,
        context: &RequestContext,
        requested: Option<&str>,
        require_authority: bool,
    ) -> std::result::Result<Option<String>, ConnectError> {
        (self.authorize)(context)?;
        if !self.local_admin && require_authority && self.bound_workspace().is_none() {
            return Err(ConnectError::permission_denied(
                "library authority required",
            ));
        }
        self.resolve_workspace_filter(requested)
    }
    async fn in_operation_scope<F: Future>(&self, future: F) -> F::Output {
        crate::runtime::operations::OPERATION_SCOPE
            .scope(
                crate::runtime::operations::OperationScope::new(Some(
                    self.management.diagnostics.clone(),
                )),
                future,
            )
            .with_subscriber(self.management.dispatch())
            .await
    }
    async fn finish<T>(
        &self,
        operation: &'static str,
        future: impl Future<Output = Result<T>>,
    ) -> ServiceResult<T> {
        self.in_operation_scope(async move {
            future
                .await
                .map(Response::new)
                .map_err(|e| Failure::record(e, operation).connect_error())
        })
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
macro_rules! scoped_unary {
    ($method:ident, $request:ty, $response:ty, $handler:ident, $workspace_field:ident) => {
        async fn $method<'a>(
            &'a self,
            context: RequestContext,
            request: ServiceRequest<'_, $request>,
        ) -> ServiceResult<impl Encodable<$response> + Send + use<'a>> {
            (self.authorize)(&context)?;
            let request = request.to_owned_message();
            self.require_workspace(&request.$workspace_field)?;
            let scope = self.effective_workspace_scope()?;
            let management = self.management.clone();
            self.finish(stringify!($method), async move {
                management.$handler(scope.as_ref(), request).await
            })
            .await
        }
    };
    ($method:ident, $request:ty, $response:ty, $handler:ident) => {
        async fn $method<'a>(
            &'a self,
            context: RequestContext,
            request: ServiceRequest<'_, $request>,
        ) -> ServiceResult<impl Encodable<$response> + Send + use<'a>> {
            (self.authorize)(&context)?;
            let request = request.to_owned_message();
            let scope = self.effective_workspace_scope()?;
            let management = self.management.clone();
            self.finish(stringify!($method), async move {
                management.$handler(scope.as_ref(), request).await
            })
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
macro_rules! trash_unary {
    ($method:ident, $request:ty, $response:ty, $workspace:expr) => {
        async fn $method<'a>(
            &'a self,
            context: RequestContext,
            request: ServiceRequest<'_, $request>,
        ) -> ServiceResult<impl Encodable<$response> + Send + use<'a>> {
            let request = request.to_owned_message();
            let scope = self.trash_scope(&context, ($workspace)(&request))?;
            self.finish(
                stringify!($method),
                self.management.$method(&scope, request),
            )
            .await
        }
    };
}
fn delete_workspace(request: &TrashMemberRequest) -> &str {
    &request.workspace_id
}
fn page_workspace(request: &RecentlyDeletedPage) -> &str {
    &request.workspace_id
}
fn key_workspace(request: &RecentlyDeletedKey) -> &str {
    &request.workspace_id
}
fn restore_workspace(request: &RestoreMemberRequest) -> &str {
    request.key.as_option().map_or("", key_workspace)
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
            self.in_operation_scope(self.management.$method(input))
                .await
                .map(|result| Response::new(<$response>::from(result)))
                .map_err($error)
        }
    };
}
impl ManagementService for Rpc {
    async fn list_media_imports<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ListMediaImportsRequest>,
    ) -> ServiceResult<impl Encodable<MediaImports> + Send + use<'a>> {
        let request = request.to_owned_message();
        let imports = self.authorize_import(&context, &request.workspace_id)?;
        self.finish(
            "list_media_imports",
            Box::pin(imports.list(&self.management, request)),
        )
        .await
    }

    async fn request_media_import<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, RequestMediaImportRequest>,
    ) -> ServiceResult<impl Encodable<MediaImport> + Send + use<'a>> {
        let request = request.to_owned_message();
        let imports = self.authorize_import(&context, &request.workspace_id)?;
        self.finish(
            "request_media_import",
            Box::pin(imports.request(&self.management, request)),
        )
        .await
    }

    async fn replica_reclamation<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ReplicaReclamationRequest>,
    ) -> ServiceResult<impl Encodable<ReplicaReclamationPage> + Send + use<'a>> {
        let request = request.to_owned_message();
        let scope = self.trash_scope(&context, &request.workspace_id)?;
        self.finish("replica_reclamation", async {
            crate::store::known_fields(&request)?;
            let page = self
                .management
                .replica_reclamation_page(&scope, &request.workspace_id, &request.after)
                .await?;
            let json = serde_json::to_vec(&page).map_err(|_| Error::Schema)?;
            if json.len() > MAX_CONTROL_BYTES / 2 {
                return Err(Error::Capacity);
            }
            Ok(ReplicaReclamationPage {
                json,
                ..Default::default()
            })
        })
        .await
    }

    local_admin_unary!(
        media_feed_admin,
        MediaFeedAdminInput,
        MediaFeedAdminReceipt,
        |management, request| Box::pin(media_feed::admin(management, request))
    );

    local_admin_unary!(
        maintenance,
        MaintenanceInput,
        MaintenanceOutput,
        |management: Arc<Management>, request: MaintenanceInput| async move {
            let command = crate::maintenance::decode(&request.json)?;
            let result = Box::pin(management.maintenance(command)).await?;
            Ok(MaintenanceOutput {
                json: crate::maintenance::encode(&result)?,
                ..Default::default()
            })
        }
    );

    async fn similar_media<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, SimilarMediaInput>,
    ) -> ServiceResult<impl Encodable<SimilarMediaOutput> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        crate::store::known_fields(&request)
            .map_err(|error| Failure::record(error, "similar_media_input").connect_error())?;
        let command = crate::similar_media::decode(&request.json)
            .map_err(|error| Failure::record(error, "similar_media_input").connect_error())?;
        let scope = self.trash_scope(&context, command.workspace_id())?;
        self.finish("similar_media", async move {
            let result = Box::pin(self.management.similar_media(&scope, command)).await?;
            Ok(SimilarMediaOutput {
                json: crate::similar_media::encode(&result)?,
                ..Default::default()
            })
        })
        .await
    }

    async fn account_inventory<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, PrivateAccountInput>,
    ) -> ServiceResult<impl Encodable<PrivateAccountOutput> + Send + use<'a>> {
        (self.authorize)(&context)?;
        if !self.local_admin {
            return Err(ConnectError::permission_denied(
                "trusted local administration required",
            ));
        }
        let request =
            crate::account_inventory::decode_command(&request.to_owned_message().private_json)
                .map_err(|error| {
                    Failure::record(error, "account_inventory_input").connect_error()
                })?;
        let reply = self
            .in_operation_scope(self.management.account_inventory(request))
            .await
            .map_err(|failure| failure.connect_error())?;
        let private_json = crate::account_inventory::encode(&reply)
            .map_err(|error| Failure::record(error, "account_inventory_reply").connect_error())?;
        Ok(Response::new(PrivateAccountOutput {
            private_json,
            ..Default::default()
        }))
    }

    async fn ensure_subscription<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, EnsureSubscriptionRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionEntry> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace_id)?;
        self.finish(
            "ensure_subscription",
            self.management.ensure_subscription(request),
        )
        .await
    }
    async fn set_subscription_enabled<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, SetSubscriptionEnabledRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionEntry> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(
            request
                .key
                .as_option()
                .map_or("", |key| key.workspace_id.as_str()),
        )?;
        self.finish(
            "set_subscription_enabled",
            self.management.set_subscription_enabled(request),
        )
        .await
    }
    async fn run_subscription_now<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, RunSubscriptionNowRequest>,
    ) -> ServiceResult<impl Encodable<RunSubscriptionNowReceipt> + Send + use<'a>> {
        let request = request.to_owned_message();
        self.require_subscription_run_authority(&context, &request.key.workspace_id)?;
        self.finish(
            "run_subscription_now",
            self.management.run_subscription_now(request),
        )
        .await
    }
    async fn update_subscription<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, UpdateSubscriptionRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionEntry> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(
            request
                .key
                .as_option()
                .map_or("", |key| key.workspace_id.as_str()),
        )?;
        self.finish(
            "update_subscription",
            self.management.update_subscription(request),
        )
        .await
    }
    async fn get_subscription<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, SubscriptionKey>,
    ) -> ServiceResult<impl Encodable<SubscriptionEntry> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace_id)?;
        self.finish(
            "get_subscription",
            self.management.get_subscription(request),
        )
        .await
    }
    async fn list_catalog_relations<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, CatalogRelationsRequest>,
    ) -> ServiceResult<impl Encodable<CatalogRelations> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace)?;
        self.finish(
            "list_catalog_relations",
            self.management.store.catalog_relations(request),
        )
        .await
    }
    trash_unary!(
        delete_member,
        TrashMemberRequest,
        MemberTrashReceipt,
        delete_workspace
    );
    trash_unary!(
        list_recently_deleted,
        RecentlyDeletedPage,
        RecentlyDeletedEntries,
        page_workspace
    );
    trash_unary!(
        get_recently_deleted,
        RecentlyDeletedKey,
        RecentlyDeletedEntry,
        key_workspace
    );
    trash_unary!(
        restore_member,
        RestoreMemberRequest,
        MemberTrashReceipt,
        restore_workspace
    );
    async fn list_subscriptions<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ListSubscriptionsRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionEntries> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace_id)?;
        self.finish(
            "list_subscriptions",
            self.management.list_subscriptions(request),
        )
        .await
    }
    async fn list_subscription_provider_groups<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ListSubscriptionProviderGroupsRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionProviderGroups> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace_id)?;
        self.finish(
            "list_subscription_provider_groups",
            self.management.list_subscription_provider_groups(request),
        )
        .await
    }
    async fn preview_paid_subscriptions<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, PaidSubscriptionPreviewRequest>,
    ) -> ServiceResult<impl Encodable<PaidSubscriptionPreview> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace_id)?;
        self.finish(
            "preview_paid_subscriptions",
            self.management.preview_paid_subscriptions(request),
        )
        .await
    }
    async fn apply_paid_subscription_sync<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ApplyPaidSubscriptionSyncRequest>,
    ) -> ServiceResult<impl Encodable<ApplyPaidSubscriptionSyncReceipt> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace_id)?;
        self.finish(
            "apply_paid_subscription_sync",
            self.management.apply_paid_subscription_sync(request),
        )
        .await
    }
    async fn get_subscription_capabilities<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, SubscriptionCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionCapabilities> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let mut request = request.to_owned_message();
        let workspace = self.resolve_workspace_filter(
            (!request.workspace_id.is_empty()).then_some(request.workspace_id.as_str()),
        )?;
        if let Some(workspace_id) = workspace {
            request.workspace_id = workspace_id;
        }
        let bound = self.bound_workspace().map(str::to_owned);
        self.finish("get_subscription_capabilities", async move {
            let mut caps = self.management.subscription_capabilities(request).await?;
            // Never leak another workspace's scheduled workspace ID on a workspace-scoped router.
            if let Some(bound) = bound
                && caps.scheduled_workspace_id.as_deref() != Some(bound.as_str())
            {
                caps.scheduled_workspace_id = None;
                caps.scheduler_running = false;
            }
            Ok(caps)
        })
        .await
    }
    async fn put_subscription_backfill<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, PutSubscriptionBackfillRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionEntry> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(
            request
                .key
                .as_option()
                .map_or("", |key| key.workspace_id.as_str()),
        )?;
        self.finish(
            "put_subscription_backfill",
            self.management.put_subscription_backfill(request),
        )
        .await
    }
    async fn seed_subscription_runtime<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, SeedSubscriptionRuntimeRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionEntry> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(
            request
                .key
                .as_option()
                .map_or("", |key| key.workspace_id.as_str()),
        )?;
        self.finish(
            "seed_subscription_runtime",
            self.management.seed_subscription_runtime(request),
        )
        .await
    }
    async fn list_subscription_runs<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, SubscriptionHistoryRequest>,
    ) -> ServiceResult<impl Encodable<SubscriptionHistory> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(
            request
                .key
                .as_option()
                .map_or("", |key| key.workspace_id.as_str()),
        )?;
        self.finish(
            "list_subscription_runs",
            self.management.list_subscription_runs(request),
        )
        .await
    }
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
            use crate::account_private::{Admission, decode};
            let receipt = match decode(&r.private_json)? {
                Admission::Library(input) => m.store.accept_private_binding(input).await?,
                Admission::Pull { account_pull_only } => {
                    m.store.accept_private_pull(account_pull_only).await?
                }
            };
            Ok(PrivateAccountOutput {
                private_json: crate::account_private::encode(&receipt)?,
                ..Default::default()
            })
        }
    );
    local_admin_unary!(
        sync_private_pull,
        PrivateAccountInput,
        PrivateAccountOutput,
        |m: Arc<Management>, r: PrivateAccountInput| async move {
            let receipt = m
                .store
                .sync_private_pull(crate::account_private::decode(&r.private_json)?)
                .await?;
            Ok(PrivateAccountOutput {
                private_json: crate::account_private::encode(&receipt)?,
                ..Default::default()
            })
        }
    );
    local_admin_unary!(
        revoke_private_pull,
        PrivateAccountInput,
        PrivateAccountOutput,
        |m: Arc<Management>, r: PrivateAccountInput| async move {
            let revision = m
                .store
                .revoke_private_pull(crate::account_private::decode(&r.private_json)?)
                .await?;
            Ok(PrivateAccountOutput {
                private_json: crate::account_private::encode(&revision)?,
                ..Default::default()
            })
        }
    );
    local_admin_unary!(
        private_ack_status,
        PrivateAccountInput,
        PrivateAccountOutput,
        |m: Arc<Management>, r: PrivateAccountInput| async move {
            let receipt = m
                .store
                .private_ack_status(crate::account_private::decode(&r.private_json)?)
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
    async fn lookup_remote<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, RemoteKey>,
    ) -> ServiceResult<impl Encodable<Record> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let bound = self.bound_workspace().map(str::to_owned);
        let management = self.management.clone();
        self.finish("lookup_remote", async move {
            management
                .store
                .lookup_remote_in_workspace(request, bound.as_deref())
                .await
        })
        .await
    }
    async fn mutate<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, Mutation>,
    ) -> ServiceResult<impl Encodable<Receipt> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let bound = self.bound_workspace().map(str::to_owned);
        let management = self.management.clone();
        self.finish("mutate", async move {
            management
                .store
                .mutate_in_workspace(request, bound.as_deref())
                .await
        })
        .await
    }
    async fn get<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, Key>,
    ) -> ServiceResult<impl Encodable<Record> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let bound = self.bound_workspace().map(str::to_owned);
        let management = self.management.clone();
        self.finish("get", async move {
            management
                .store
                .get_in_workspace(request, bound.as_deref())
                .await
        })
        .await
    }
    async fn list<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, Page>,
    ) -> ServiceResult<impl Encodable<Records> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let bound = self.bound_workspace().map(str::to_owned);
        let management = self.management.clone();
        self.finish("list", async move {
            management
                .store
                .list_in_workspace(request, bound.as_deref())
                .await
        })
        .await
    }
    async fn read_changes<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ChangesRequest>,
    ) -> ServiceResult<impl Encodable<Changes> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let bound = self.bound_workspace().map(str::to_owned);
        let management = self.management.clone();
        self.finish("read_changes", async move {
            management
                .store
                .changes_in_workspace(request, bound.as_deref())
                .await
        })
        .await
    }
    unary!(
        put_credential,
        CredentialWrite,
        CredentialStatus,
        |m: Arc<Management>, r: CredentialWrite| async move {
            m.put_credential(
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
            m.resolve_credential(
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
            m.restore_credential(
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
    async fn submit_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, Submit>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let bound = self.bound_workspace().map(str::to_owned);
        self.finish("submit_job", async move {
            if let Some(workspace) = bound {
                let record = self
                    .management
                    .store
                    .get(Key {
                        kind: "source".into(),
                        id: request.source_id.clone(),
                        ..Default::default()
                    })
                    .await?;
                let belongs = matches!(
                    record.value,
                    Some(record::Value::Source(ref source)) if source.workspace_id == workspace
                );
                if !belongs {
                    return Err(Error::NotFound);
                }
            }
            self.management.submit(request).await
        })
        .await
    }
    async fn start_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, Start>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let bound = self.bound_workspace().map(str::to_owned);
        let admission_receipt = request
            .return_on_admission
            .then(|| request.command_id.clone());
        let bound_for_start = bound.clone();
        let execution = self
            .finish("start_job", async move {
                if let Some(workspace) = bound_for_start.as_deref() {
                    self.management
                        .binding_in_workspace(&request.command_id, Some(workspace))
                        .await?;
                }
                self.management.start(request).await
            })
            .await?
            .body;
        if let Some(command) = admission_receipt {
            return self
                .finish(
                    "start_job",
                    self.management.job_in_workspace(&command, bound.as_deref()),
                )
                .await;
        }
        execution
            .wait()
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    async fn retry_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, RetryJobRequest>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        let mut request = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, request.workspace_id.as_deref(), true)?;
        request.workspace_id = effective_ws.clone();
        let return_on_admission = request.return_on_admission;
        let (target_command_id, execution) = self
            .finish("retry_job", self.management.retry_job(request))
            .await?
            .body;
        if return_on_admission {
            return self
                .finish(
                    "retry_job",
                    self.management
                        .job_in_workspace(&target_command_id, effective_ws.as_deref()),
                )
                .await;
        }
        execution
            .wait()
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    async fn repair_projections<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, RepairProjectionsRequest>,
    ) -> ServiceResult<impl Encodable<RepairProjectionsResponse> + Send + use<'a>> {
        let request = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, request.workspace_id.as_deref(), true)?;
        self.finish(
            "repair_projections",
            self.management.repair_pending_projections_in_workspace(
                request.command_id.as_deref(),
                effective_ws.as_deref(),
            ),
        )
        .await
    }
    async fn pause_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        let key = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, key.workspace_id.as_deref(), false)?;
        self.finish(
            "pause_job",
            self.management
                .pause_in_workspace(&key.command_id, effective_ws.as_deref()),
        )
        .await
    }
    async fn resume_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        let key = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, key.workspace_id.as_deref(), false)?;
        self.finish(
            "resume_job",
            self.management
                .resume_in_workspace(&key.command_id, effective_ws.as_deref()),
        )
        .await
    }
    async fn wait_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let key = request.to_owned_message();
        let workspace = self.resolve_workspace_filter(key.workspace_id.as_deref())?;
        self.management
            .wait_in_workspace(&key.command_id, workspace.as_deref())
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
        let key = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, key.workspace_id.as_deref(), false)?;
        self.management
            .cancel_in_workspace(&key.command_id, effective_ws.as_deref())
            .with_subscriber(self.management.dispatch())
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    async fn get_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        let key = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, key.workspace_id.as_deref(), false)?;
        self.finish(
            "get_job",
            self.management
                .job_in_workspace(&key.command_id, effective_ws.as_deref()),
        )
        .await
    }
    async fn get_job_progress<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<JobProgress> + Send + use<'a>> {
        let key = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, key.workspace_id.as_deref(), false)?;
        self.finish(
            "get_job_progress",
            self.management
                .progress_in_workspace(&key.command_id, effective_ws.as_deref()),
        )
        .await
    }
    async fn watch_job_progress(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<connectrpc::ServiceStream<impl Encodable<JobProgress> + Send + use<>>> {
        let key = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, key.workspace_id.as_deref(), false)?;
        let stream = self
            .finish("watch_job_progress", async {
                if let Some(workspace_id) = effective_ws {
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
        // A grant may be withdrawn while the job is idle. Check after the
        // wait so the next frame cannot escape under the original admission.
        Response::stream_ok(futures::stream::try_unfold(
            (stream, self.authorize.clone(), context),
            |(mut stream, authorize, context)| async move {
                let Some(value) = stream.message().await else {
                    return Ok(None);
                };
                authorize(&context)?;
                Ok(Some((value, (stream, authorize, context))))
            },
        ))
    }
    async fn report_delegated_progress<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ReportDelegatedProgressRequest>,
    ) -> ServiceResult<impl Encodable<ReportDelegatedProgressResponse> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        let workspace = self.resolve_workspace_filter(request.workspace_id.as_deref())?;
        self.finish("report_delegated_progress", async move {
            crate::store::known_fields(&request)?;
            let report = request
                .report
                .into_option()
                .ok_or(Error::Invalid("delegated progress report required"))?;
            crate::store::uuid(&report.command_id)?;
            if report.attempt == 0 {
                return Err(Error::Invalid("delegated progress attempt required"));
            }
            if request.claim_token.len() != 64
                || !request.claim_token.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(Error::Invalid("delegated claim token required"));
            }
            if workspace.is_some() {
                self.management
                    .binding_in_workspace(&report.command_id, workspace.as_deref())
                    .await?;
            }
            let proof = weft_ingest::jobs::JobLeaseProof {
                key: crate::store::job_key(&report.command_id)?,
                attempt: report.attempt,
                token: request.claim_token,
            };
            self.management
                .report_subscription_pull_progress(&proof, report)
                .await
        })
        .await
    }
    async fn list_jobs<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobPage>,
    ) -> ServiceResult<impl Encodable<Jobs> + Send + use<'a>> {
        let mut request = request.to_owned_message();
        let effective_ws =
            self.authorized_workspace(&context, request.workspace_id.as_deref(), false)?;
        request.workspace_id = effective_ws.clone();
        self.finish(
            "list_jobs",
            Box::pin(
                self.management
                    .jobs_in_workspace(request, effective_ws.as_deref()),
            ),
        )
        .await
    }
    async fn list_job_targets<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ListJobTargetsRequest>,
    ) -> ServiceResult<impl Encodable<ListJobTargetsResponse> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let mut request = request.to_owned_message();
        request.workspace_id = self.resolve_workspace_filter(request.workspace_id.as_deref())?;
        self.finish("list_job_targets", self.management.job_targets(request))
            .await
    }
    async fn list_job_results<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, MappingPage>,
    ) -> ServiceResult<impl Encodable<JobResults> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let mut request = request.to_owned_message();
        request.workspace_id = self.resolve_workspace_filter(request.workspace_id.as_deref())?;
        self.finish("list_job_results", self.management.job_results(request))
            .await
    }
    async fn list_mappings<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, MappingPage>,
    ) -> ServiceResult<impl Encodable<Mappings> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let mut request = request.to_owned_message();
        request.workspace_id = self.resolve_workspace_filter(request.workspace_id.as_deref())?;
        self.finish("list_mappings", self.management.mappings(request))
            .await
    }
    async fn resolve_local_source<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, ResolveLocal>,
    ) -> ServiceResult<impl Encodable<Receipt> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace_id)?;
        self.finish(
            "resolve_local_source",
            self.management.resolve_local_source(request),
        )
        .await
    }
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
    // The same node-management capability as ImportRoutes permits secret
    // writes. Neither request can return the link or the downloaded document.
    unary!(
        subscribe_routes,
        RouteSubscribe,
        Empty,
        |m: Arc<Management>, r| async move {
            m.subscribe_routes(r).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        refresh_routes,
        RouteRefresh,
        Empty,
        |m: Arc<Management>, r| async move {
            m.refresh_routes(r).await?;
            Ok(Empty::default())
        }
    );
    async fn get_status_digest<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, StatusDigestRequest>,
    ) -> ServiceResult<impl Encodable<StatusDigest> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let mut request = request.to_owned_message();
        request.workspace_id = self.resolve_workspace_filter(request.workspace_id.as_deref())?;
        self.finish("get_status_digest", self.management.status_digest(request))
            .await
    }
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
    scoped_unary!(
        promote_local_member,
        PromoteLocalMemberRequest,
        PromoteLocalMemberResponse,
        rpc_promote_local_member,
        workspace_id
    );
    scoped_unary!(
        promote_work,
        PromoteWorkRequest,
        PromoteWorkResponse,
        rpc_promote_work,
        workspace_id
    );
    async fn patch_catalog_metadata<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, PatchCatalogMetadataRequest>,
    ) -> ServiceResult<impl Encodable<PatchCatalogMetadataResponse> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let request = request.to_owned_message();
        self.require_workspace(&request.workspace_id)?;
        let scope = self.effective_workspace_scope()?;
        let management = self.management.clone();
        let allow_lock_override = self.local_admin || self.allow_lock_override;
        self.finish("patch_catalog_metadata", async move {
            management
                .rpc_patch_catalog_metadata(scope.as_ref(), request, allow_lock_override)
                .await
        })
        .await
    }
    scoped_unary!(
        enrich_scan,
        EnrichScanRequest,
        EnrichScanResponse,
        rpc_enrich_scan,
        workspace_id
    );
    scoped_unary!(
        enrich_fetch,
        EnrichFetchRequest,
        EnrichFetchResponse,
        rpc_enrich_fetch
    );
    scoped_unary!(
        enrich_preview,
        EnrichPreviewRequest,
        EnrichPreviewResponse,
        rpc_enrich_preview
    );
    scoped_unary!(
        enrich_resolve_decision,
        EnrichResolveDecisionRequest,
        EnrichResolveDecisionResponse,
        rpc_enrich_resolve_decision
    );
    scoped_unary!(
        enrich_apply,
        EnrichApplyRequest,
        EnrichApplyResponse,
        rpc_enrich_apply
    );
    scoped_unary!(
        enrich_status,
        EnrichStatusRequest,
        EnrichStatusResponse,
        rpc_enrich_status
    );
    scoped_unary!(
        enrich_cancel,
        EnrichCancelRequest,
        EnrichCancelResponse,
        rpc_enrich_cancel
    );
    scoped_unary!(
        link_person_identity,
        LinkPersonIdentityRequest,
        PersonMutationResponse,
        rpc_link_person_identity,
        workspace_id
    );
    scoped_unary!(
        unlink_person_identity,
        UnlinkPersonIdentityRequest,
        PersonMutationResponse,
        rpc_unlink_person_identity,
        workspace_id
    );
    scoped_unary!(
        merge_persons,
        MergePersonsRequest,
        PersonMutationResponse,
        rpc_merge_persons,
        workspace_id
    );
    scoped_unary!(
        set_tag_alias,
        SetTagAliasRequest,
        TagTaxonomyMutationResponse,
        rpc_set_tag_alias,
        workspace_id
    );
    scoped_unary!(
        remove_tag_alias,
        RemoveTagAliasRequest,
        TagTaxonomyMutationResponse,
        rpc_remove_tag_alias,
        workspace_id
    );
    scoped_unary!(
        set_tag_parent,
        SetTagParentRequest,
        TagTaxonomyMutationResponse,
        rpc_set_tag_parent,
        workspace_id
    );
    scoped_unary!(
        remove_tag_parent,
        RemoveTagParentRequest,
        TagTaxonomyMutationResponse,
        rpc_remove_tag_parent,
        workspace_id
    );
    scoped_unary!(
        list_tag_taxonomy_conflicts,
        ListTagTaxonomyConflictsRequest,
        ListTagTaxonomyConflictsResponse,
        rpc_list_tag_taxonomy_conflicts,
        workspace_id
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
    serve_local_with_router(management, connectrpc::Router::new(), listener, stop).await
}

/// Serve a caller-owned listener in a private directory with caller-supplied
/// local-only Connect routes composed onto the same Unix domain socket.
pub async fn serve_local_with_router(
    management: Arc<Management>,
    extra_router: connectrpc::Router,
    listener: tokio::net::UnixListener,
    stop: CancellationToken,
) -> std::io::Result<()> {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        service::TowerToHyperService,
    };
    let admission_stop = stop.clone();
    let rpc = Rpc::local_admin(
        management,
        Arc::new(move |context| {
            if admission_stop.is_cancelled() {
                return Err(ConnectError::unavailable("local management is stopping"));
            }
            if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some()
            {
                Err(ConnectError::permission_denied("local management endpoint"))
            } else {
                Ok(())
            }
        }),
    );
    let service = connectrpc::ConnectRpcService::new(Arc::new(rpc).register(extra_router))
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
                    tokio::select! {
                        _ = &mut connection => {},
                        _ = stop.cancelled() => {
                            // Let stop-aware streams flush their final response (including
                            // grant release acknowledgements) without waiting on idle peers.
                            connection.as_mut().graceful_shutdown();
                            let _ = tokio::time::timeout(std::time::Duration::from_secs(1), connection).await;
                        }
                    }
                });
            }
        }
    };
    drop(listener);
    if result.is_err() {
        connections.abort_all();
    }
    while connections.join_next().await.is_some() {}
    result
}
