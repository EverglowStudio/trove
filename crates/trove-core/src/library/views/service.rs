//! Store-side Connect RPC service and client for ordered app-view keyset pagination,
//! anchor relocation, and complete Work / Similar cluster media member resolution.
//!
//! Mirrors `catalog::search::SearchService`: executes `AppViewEngine` directly against
//! the store-holding `Owner` (sharing one incremental projection + compact index cache
//! across all requests), enforces strict workspace authorization, and returns ONLY
//! bounded page windows (`<= 128` rows) or one target's full ordered member sequence so
//! IPC and remote clients never enumerate all Works or Similars over the wire.

use super::{
    ViewSpec,
    engine::{
        ResolvedSimilarClusterMembers, ResolvedWorkMembers, ViewAnchor, ViewIndexCacheStats,
        ViewProjectionStats, ViewQueryPage, ViewQueryRequest,
    },
};
use crate::library::{ItemQueryScope, ItemReadVersion, ItemSpaceKey, Library};
use connectrpc::{Limits, RequestContext, Response, ServiceRequest, ServiceResult};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use weft_core::{ConnectError, client::Client, service::Owner};

#[allow(clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_view_query.rs"));
}

use proto::trove::library::views::v1 as wire;

pub const QUERY_VIEW_PAGE_PATH: &str = "/trove.library.views.v1.ViewQuery/QueryViewPage";
pub const LOCATE_VIEW_ANCHOR_PATH: &str = "/trove.library.views.v1.ViewQuery/LocateViewAnchor";
pub const RESOLVE_WORK_MEMBERS_PATH: &str = "/trove.library.views.v1.ViewQuery/ResolveWorkMembers";
pub const VIEW_QUERY_PATHS: [&str; 3] = [
    QUERY_VIEW_PAGE_PATH,
    LOCATE_VIEW_ANCHOR_PATH,
    RESOLVE_WORK_MEMBERS_PATH,
];

const MAX_REQUEST_JSON: usize = 256 * 1024;
const MAX_REPLY_JSON: usize = 4 * 1024 * 1024;

/// Target view definition for `QueryViewPage` / `LocateViewAnchor`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewQueryTarget {
    Spec { spec: Box<ViewSpec> },
    SavedView { view_id: String },
}

/// Request payload for store-side ordered view pagination.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryViewPagePayload {
    pub target: ViewQueryTarget,
    #[serde(default)]
    pub request: ViewQueryRequest,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_display_fields: Vec<String>,
}

/// Request payload for store-side viewport anchor relocation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocateViewAnchorPayload {
    pub target: ViewQueryTarget,
    #[serde(default = "default_query_scope")]
    pub scope: ItemQueryScope,
    pub anchor: ViewAnchor,
    pub limit: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_display_fields: Vec<String>,
}

/// Target entity for `ResolveWorkMembers`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResolveMembersTarget {
    Work { work_id: String },
    SimilarCluster { cluster_id: String },
}

/// Request payload for resolving the full ordered media sequence of one Work or Similar cluster.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveWorkMembersPayload {
    pub target: ResolveMembersTarget,
    #[serde(default = "default_query_scope")]
    pub scope: ItemQueryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_read_version: Option<ItemReadVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_tz: Option<String>,
}

/// Typed full ordered media sequence returned by `ResolveWorkMembers`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResolvedMediaSequence {
    Work(Box<ResolvedWorkMembers>),
    SimilarCluster(Box<ResolvedSimilarClusterMembers>),
}

fn default_query_scope() -> ItemQueryScope {
    ItemQueryScope::All
}

/// Request-scoped workspace authorizer invoked on every `ViewQueryService` RPC before touching `Owner`.
pub type WorkspaceAuthorizer =
    Arc<dyn Fn(&RequestContext, &str) -> Result<(), ConnectError> + Send + Sync>;

/// Store-side Connect RPC service executing `AppViewEngine` directly against the
/// store-owning `Owner`.
///
/// Mount on trusted local IPC (`ViewQueryService::local(owner)`), or on an authenticated
/// listener locked to exactly one workspace (`ViewQueryService::for_workspace(owner, ws)`).
/// Shares one `Client::direct(owner)` across all calls so incremental change-log
/// projections and compact sorted view indices stay warm across requests.
pub struct ViewQueryService {
    owner: Arc<Owner>,
    direct_client: Client,
    workspace: Option<String>,
    authorizer: Option<WorkspaceAuthorizer>,
}

impl ViewQueryService {
    /// Serve local IPC requests for any workspace on `owner`.
    pub fn local(owner: Arc<Owner>) -> Self {
        let direct_client = Client::direct(owner.clone());
        Self {
            owner,
            direct_client,
            workspace: None,
            authorizer: None,
        }
    }

    /// Serve requests strictly restricted to one authorized `workspace` on `owner`.
    pub fn for_workspace(owner: Arc<Owner>, workspace: impl Into<String>) -> Self {
        let direct_client = Client::direct(owner.clone());
        Self {
            owner,
            direct_client,
            workspace: Some(workspace.into()),
            authorizer: None,
        }
    }

    /// Attach a dynamic request-level workspace authorizer enforced on every RPC
    /// (for example, local UDS file-grant and `x-trove-workspace` scoping).
    pub fn with_workspace_authorizer(mut self, authorizer: WorkspaceAuthorizer) -> Self {
        self.authorizer = Some(authorizer);
        self
    }

    /// Register all `ViewQuery` RPC routes with bounded message limits on `router`.
    pub fn register(self, router: connectrpc::Router) -> connectrpc::Router {
        Arc::new(self).register_shared(router)
    }

    /// Register a shared `Arc<ViewQueryService>` on `router` so the caller can retain a handle
    /// to inspect server-side `cache_stats()` and `projection_stats()`.
    pub fn register_shared(self: Arc<Self>, router: connectrpc::Router) -> connectrpc::Router {
        let limits = Limits::default()
            .with_max_request_body_size(MAX_REQUEST_JSON * 2)
            .with_max_message_size(MAX_REPLY_JSON * 2)
            .with_element_memory_limit(MAX_REPLY_JSON * 2);
        wire::ViewQueryExt::register(self, router)
            .with_route_limits(QUERY_VIEW_PAGE_PATH, limits)
            .with_route_limits(LOCATE_VIEW_ANCHOR_PATH, limits)
            .with_route_limits(RESOLVE_WORK_MEMBERS_PATH, limits)
    }

    /// Read-only diagnostics for the server-side version-bound compact index cache.
    pub fn cache_stats(&self) -> ViewIndexCacheStats {
        let lib = self.library_for_workspace(self.workspace.as_deref().unwrap_or("default"));
        lib.view_engine().cache_stats()
    }

    /// Read-only diagnostics for the server-side incremental fact projections.
    pub fn projection_stats(&self) -> ViewProjectionStats {
        let lib = self.library_for_workspace(self.workspace.as_deref().unwrap_or("default"));
        lib.view_engine().projection_stats()
    }

    fn library_for_workspace(&self, workspace_id: &str) -> Library {
        Library::local_with_client(
            self.direct_client.clone(),
            self.owner.clone(),
            workspace_id.to_owned(),
        )
    }

    fn authorize(&self, ctx: &RequestContext, workspace_id: &str) -> Result<(), ConnectError> {
        if ctx.header("x-weft-remote").is_some() || ctx.header("x-weft-pair").is_some() {
            return Err(ConnectError::permission_denied(
                "view query requires the target Library endpoint",
            ));
        }
        if workspace_id.is_empty() || workspace_id.len() > 128 || workspace_id.contains('\0') {
            return Err(ConnectError::invalid_argument(
                "invalid view query workspace_id",
            ));
        }
        if self
            .workspace
            .as_deref()
            .is_some_and(|space| space != workspace_id)
        {
            return Err(ConnectError::permission_denied(
                "view query workspace is not authorized",
            ));
        }
        if let Some(authorizer) = &self.authorizer {
            authorizer(ctx, workspace_id)?;
        }
        Ok(())
    }
}

async fn execute_query_view_page(
    library: &Library,
    payload: QueryViewPagePayload,
) -> Result<ViewQueryPage, ConnectError> {
    let spec = match payload.target {
        ViewQueryTarget::Spec { spec } => *spec,
        ViewQueryTarget::SavedView { view_id } => library.view_store().get(view_id).await?.spec,
    };
    library
        .view_engine()
        .query_spec_with_display_fields(&spec, payload.request, &payload.extra_display_fields)
        .await
}

async fn execute_locate_view_anchor(
    library: &Library,
    payload: LocateViewAnchorPayload,
) -> Result<ViewQueryPage, ConnectError> {
    let spec = match payload.target {
        ViewQueryTarget::Spec { spec } => *spec,
        ViewQueryTarget::SavedView { view_id } => library.view_store().get(view_id).await?.spec,
    };
    library
        .view_engine()
        .locate_anchor_with_display_fields(
            &spec,
            payload.scope,
            payload.anchor,
            payload.limit,
            &payload.extra_display_fields,
        )
        .await
}

async fn execute_resolve_work_members(
    library: &Library,
    payload: ResolveWorkMembersPayload,
) -> Result<ResolvedMediaSequence, ConnectError> {
    let engine = library.view_engine();
    match payload.target {
        ResolveMembersTarget::Work { work_id } => {
            let resolved = engine
                .resolve_work_members(
                    &work_id,
                    &payload.scope,
                    payload.expected_read_version.as_ref(),
                    payload.group_tz.as_deref(),
                )
                .await?;
            Ok(ResolvedMediaSequence::Work(Box::new(resolved)))
        }
        ResolveMembersTarget::SimilarCluster { cluster_id } => {
            let resolved = engine
                .resolve_similar_cluster_members(
                    &cluster_id,
                    &payload.scope,
                    payload.expected_read_version.as_ref(),
                    payload.group_tz.as_deref(),
                )
                .await?;
            Ok(ResolvedMediaSequence::SimilarCluster(Box::new(resolved)))
        }
    }
}

#[allow(refining_impl_trait)]
impl wire::ViewQuery for ViewQueryService {
    async fn query_view_page(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::QueryViewPageRequest>,
    ) -> ServiceResult<wire::QueryViewPageResponse> {
        let request = request.to_owned_message();
        self.authorize(&ctx, &request.workspace_id)?;
        if request.request_json.len() > MAX_REQUEST_JSON {
            return Err(ConnectError::resource_exhausted(
                "view query request is too large",
            ));
        }
        let payload: QueryViewPagePayload = serde_json::from_slice(&request.request_json)
            .map_err(|_| ConnectError::invalid_argument("invalid view query request"))?;
        let library = self.library_for_workspace(&request.workspace_id);
        let page = execute_query_view_page(&library, payload).await?;
        let page_json = serde_json::to_vec(&page)
            .map_err(|_| ConnectError::internal("view query response encoding failed"))?;
        if page_json.len() > MAX_REPLY_JSON {
            return Err(ConnectError::resource_exhausted(
                "view query response is too large",
            ));
        }
        Ok(Response::new(wire::QueryViewPageResponse {
            page_json,
            ..Default::default()
        }))
    }

    async fn locate_view_anchor(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::LocateViewAnchorRequest>,
    ) -> ServiceResult<wire::LocateViewAnchorResponse> {
        let request = request.to_owned_message();
        self.authorize(&ctx, &request.workspace_id)?;
        if request.request_json.len() > MAX_REQUEST_JSON {
            return Err(ConnectError::resource_exhausted(
                "locate view anchor request is too large",
            ));
        }
        let payload: LocateViewAnchorPayload = serde_json::from_slice(&request.request_json)
            .map_err(|_| ConnectError::invalid_argument("invalid locate view anchor request"))?;
        let library = self.library_for_workspace(&request.workspace_id);
        let page = execute_locate_view_anchor(&library, payload).await?;
        let page_json = serde_json::to_vec(&page)
            .map_err(|_| ConnectError::internal("locate view anchor response encoding failed"))?;
        if page_json.len() > MAX_REPLY_JSON {
            return Err(ConnectError::resource_exhausted(
                "locate view anchor response is too large",
            ));
        }
        Ok(Response::new(wire::LocateViewAnchorResponse {
            page_json,
            ..Default::default()
        }))
    }

    async fn resolve_work_members(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::ResolveWorkMembersRequest>,
    ) -> ServiceResult<wire::ResolveWorkMembersResponse> {
        let request = request.to_owned_message();
        self.authorize(&ctx, &request.workspace_id)?;
        if request.request_json.len() > MAX_REQUEST_JSON {
            return Err(ConnectError::resource_exhausted(
                "resolve work members request is too large",
            ));
        }
        let payload: ResolveWorkMembersPayload = serde_json::from_slice(&request.request_json)
            .map_err(|_| ConnectError::invalid_argument("invalid resolve work members request"))?;
        let library = self.library_for_workspace(&request.workspace_id);
        let resolved = execute_resolve_work_members(&library, payload).await?;
        let response_json = serde_json::to_vec(&resolved)
            .map_err(|_| ConnectError::internal("resolve work members response encoding failed"))?;
        if response_json.len() > MAX_REPLY_JSON {
            return Err(ConnectError::resource_exhausted(
                "resolve work members response is too large",
            ));
        }
        Ok(Response::new(wire::ResolveWorkMembersResponse {
            response_json,
            ..Default::default()
        }))
    }
}

/// Client for store-side ordered view pagination, anchor relocation, and Work/Similar
/// member sequence resolution.
///
/// Obeys the platform transport invariant: same-instance calls execute directly against
/// the local `Owner` (sharing its incremental projection cache), while IPC and remote
/// connections issue Connect RPCs to `ViewQueryService` without enumerating full collections
/// on the client.
#[derive(Clone)]
pub struct ViewQueryClient {
    client: Client,
    space: ItemSpaceKey,
    local_owner: Option<Arc<Owner>>,
}

impl ViewQueryClient {
    /// Create a client targeting `workspace_id` over an existing Weft `Client` (RPC or direct).
    pub fn new(client: Client, workspace_id: impl Into<String>) -> Self {
        Self {
            client,
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: workspace_id.into(),
            },
            local_owner: None,
        }
    }

    /// Create a same-instance direct client backed by a local `Owner`.
    pub fn local(owner: Arc<Owner>, workspace_id: impl Into<String>) -> Self {
        Self {
            client: Client::direct(owner.clone()),
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: workspace_id.into(),
            },
            local_owner: Some(owner),
        }
    }

    /// Borrow the connection, workspace, and optional local `Owner` from an existing `Library`.
    pub fn from_library(library: &Library) -> Self {
        Self {
            client: library.client.clone(),
            space: library.space(),
            local_owner: library.local_owner().cloned(),
        }
    }

    fn local_library(&self) -> Option<Library> {
        if let Some(owner) = &self.local_owner {
            return Some(Library::local_with_client(
                self.client.clone(),
                owner.clone(),
                self.space.workspace_id.clone(),
            ));
        }
        if self.client.connection().is_none() {
            return Some(Library::new(
                self.client.clone(),
                self.space.workspace_id.clone(),
            ));
        }
        None
    }

    /// Query one ordered page of an in-memory `ViewSpec`.
    pub async fn query_view_page(
        &self,
        spec: &ViewSpec,
        request: ViewQueryRequest,
        extra_display_fields: &[String],
    ) -> Result<ViewQueryPage, ConnectError> {
        self.query_page_payload(QueryViewPagePayload {
            target: ViewQueryTarget::Spec {
                spec: Box::new(spec.clone()),
            },
            request,
            extra_display_fields: extra_display_fields.to_vec(),
        })
        .await
    }

    /// Query one ordered page of a persisted `trove:view` Item by ID.
    pub async fn query_saved_view_page(
        &self,
        view_id: String,
        request: ViewQueryRequest,
        extra_display_fields: &[String],
    ) -> Result<ViewQueryPage, ConnectError> {
        self.query_page_payload(QueryViewPagePayload {
            target: ViewQueryTarget::SavedView { view_id },
            request,
            extra_display_fields: extra_display_fields.to_vec(),
        })
        .await
    }

    /// Execute a `QueryViewPagePayload` directly or over Connect RPC.
    pub async fn query_page_payload(
        &self,
        payload: QueryViewPagePayload,
    ) -> Result<ViewQueryPage, ConnectError> {
        if let Some(library) = self.local_library() {
            return execute_query_view_page(&library, payload).await;
        }
        let request_json = serde_json::to_vec(&payload)
            .map_err(|_| ConnectError::invalid_argument("invalid view query request"))?;
        if request_json.len() > MAX_REQUEST_JSON {
            return Err(ConnectError::resource_exhausted(
                "view query request is too large",
            ));
        }
        let (transport, config) = self.client.connection().ok_or_else(|| {
            ConnectError::failed_precondition("direct view query requires local Library")
        })?;
        let workspace_id = self.space.workspace_id.clone();
        self.client
            .run(async move {
                let response = wire::ViewQueryClient::new(
                    transport,
                    config
                        .with_default_max_message_size(MAX_REPLY_JSON * 2)
                        .with_default_element_memory_limit(MAX_REPLY_JSON * 2),
                )
                .query_view_page(wire::QueryViewPageRequest {
                    workspace_id,
                    request_json,
                    ..Default::default()
                })
                .await?
                .into_owned();
                serde_json::from_slice(&response.page_json)
                    .map_err(|_| ConnectError::internal("invalid view query response"))
            })
            .await
    }

    /// Relocate a viewport around `anchor` for an in-memory `ViewSpec`.
    pub async fn locate_view_anchor(
        &self,
        spec: &ViewSpec,
        scope: ItemQueryScope,
        anchor: ViewAnchor,
        limit: u32,
        extra_display_fields: &[String],
    ) -> Result<ViewQueryPage, ConnectError> {
        self.locate_anchor_payload(LocateViewAnchorPayload {
            target: ViewQueryTarget::Spec {
                spec: Box::new(spec.clone()),
            },
            scope,
            anchor,
            limit,
            extra_display_fields: extra_display_fields.to_vec(),
        })
        .await
    }

    /// Relocate a viewport around `anchor` for a persisted `trove:view` Item by ID.
    pub async fn locate_saved_view_anchor(
        &self,
        view_id: String,
        scope: ItemQueryScope,
        anchor: ViewAnchor,
        limit: u32,
        extra_display_fields: &[String],
    ) -> Result<ViewQueryPage, ConnectError> {
        self.locate_anchor_payload(LocateViewAnchorPayload {
            target: ViewQueryTarget::SavedView { view_id },
            scope,
            anchor,
            limit,
            extra_display_fields: extra_display_fields.to_vec(),
        })
        .await
    }

    /// Execute a `LocateViewAnchorPayload` directly or over Connect RPC.
    pub async fn locate_anchor_payload(
        &self,
        payload: LocateViewAnchorPayload,
    ) -> Result<ViewQueryPage, ConnectError> {
        if let Some(library) = self.local_library() {
            return execute_locate_view_anchor(&library, payload).await;
        }
        let request_json = serde_json::to_vec(&payload)
            .map_err(|_| ConnectError::invalid_argument("invalid locate view anchor request"))?;
        if request_json.len() > MAX_REQUEST_JSON {
            return Err(ConnectError::resource_exhausted(
                "locate view anchor request is too large",
            ));
        }
        let (transport, config) = self.client.connection().ok_or_else(|| {
            ConnectError::failed_precondition("direct locate view anchor requires local Library")
        })?;
        let workspace_id = self.space.workspace_id.clone();
        self.client
            .run(async move {
                let response = wire::ViewQueryClient::new(
                    transport,
                    config
                        .with_default_max_message_size(MAX_REPLY_JSON * 2)
                        .with_default_element_memory_limit(MAX_REPLY_JSON * 2),
                )
                .locate_view_anchor(wire::LocateViewAnchorRequest {
                    workspace_id,
                    request_json,
                    ..Default::default()
                })
                .await?
                .into_owned();
                serde_json::from_slice(&response.page_json)
                    .map_err(|_| ConnectError::internal("invalid locate view anchor response"))
            })
            .await
    }

    /// Resolve the full ordered visible media member sequence for one Work.
    pub async fn resolve_work_members(
        &self,
        work_id: String,
        scope: ItemQueryScope,
        expected_read_version: Option<ItemReadVersion>,
        group_tz: Option<String>,
    ) -> Result<ResolvedWorkMembers, ConnectError> {
        match self
            .resolve_members(ResolveWorkMembersPayload {
                target: ResolveMembersTarget::Work { work_id },
                scope,
                expected_read_version,
                group_tz,
            })
            .await?
        {
            ResolvedMediaSequence::Work(w) => Ok(*w),
            _ => Err(ConnectError::internal(
                "unexpected response variant for resolve_work_members",
            )),
        }
    }

    /// Resolve the full ordered visible member sequence for one Similar cluster.
    pub async fn resolve_similar_cluster_members(
        &self,
        cluster_id: String,
        scope: ItemQueryScope,
        expected_read_version: Option<ItemReadVersion>,
        group_tz: Option<String>,
    ) -> Result<ResolvedSimilarClusterMembers, ConnectError> {
        match self
            .resolve_members(ResolveWorkMembersPayload {
                target: ResolveMembersTarget::SimilarCluster { cluster_id },
                scope,
                expected_read_version,
                group_tz,
            })
            .await?
        {
            ResolvedMediaSequence::SimilarCluster(c) => Ok(*c),
            _ => Err(ConnectError::internal(
                "unexpected response variant for resolve_similar_cluster_members",
            )),
        }
    }

    /// Execute a `ResolveWorkMembersPayload` directly or over Connect RPC.
    pub async fn resolve_members(
        &self,
        payload: ResolveWorkMembersPayload,
    ) -> Result<ResolvedMediaSequence, ConnectError> {
        if let Some(library) = self.local_library() {
            return execute_resolve_work_members(&library, payload).await;
        }
        let request_json = serde_json::to_vec(&payload)
            .map_err(|_| ConnectError::invalid_argument("invalid resolve work members request"))?;
        if request_json.len() > MAX_REQUEST_JSON {
            return Err(ConnectError::resource_exhausted(
                "resolve work members request is too large",
            ));
        }
        let (transport, config) = self.client.connection().ok_or_else(|| {
            ConnectError::failed_precondition("direct resolve work members requires local Library")
        })?;
        let workspace_id = self.space.workspace_id.clone();
        self.client
            .run(async move {
                let response = wire::ViewQueryClient::new(
                    transport,
                    config
                        .with_default_max_message_size(MAX_REPLY_JSON * 2)
                        .with_default_element_memory_limit(MAX_REPLY_JSON * 2),
                )
                .resolve_work_members(wire::ResolveWorkMembersRequest {
                    workspace_id,
                    request_json,
                    ..Default::default()
                })
                .await?
                .into_owned();
                serde_json::from_slice(&response.response_json)
                    .map_err(|_| ConnectError::internal("invalid resolve work members response"))
            })
            .await
    }
}
