use super::{SearchPage, SearchReadiness, SearchRequest};
use connectrpc::{Limits, RequestContext, Response, ServiceRequest, ServiceResult};
use std::sync::Arc;
use weft_core::{ConnectError, client::Client, items::ItemSpaceKey, service::Owner};

#[allow(clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_catalog_search.rs"));
}

use proto::trove::library::search::v1 as wire;

pub const SEARCH_PATH: &str = "/trove.library.search.v1.CatalogSearch/Search";
pub const READINESS_PATH: &str = "/trove.library.search.v1.CatalogSearch/Readiness";
const MAX_QUERY_JSON: usize = 128 * 1024;
const MAX_REPLY_JSON: usize = 2 * 1024 * 1024;
const MAX_READINESS_JSON: usize = 64 * 1024;

/// Request-scoped workspace authorizer invoked on every `SearchService` RPC before touching `Owner`.
pub type WorkspaceAuthorizer =
    Arc<dyn Fn(&RequestContext, &str) -> Result<(), ConnectError> + Send + Sync>;

/// Mount on trusted local IPC, or on the authenticated listener for exactly
/// one configured Library workspace. The host continues to authenticate IPC
/// and peer requests using its existing transport.
pub struct SearchService {
    owner: Arc<Owner>,
    workspace: Option<String>,
    authorizer: Option<WorkspaceAuthorizer>,
}

impl SearchService {
    pub fn local(owner: Arc<Owner>) -> Self {
        Self {
            owner,
            workspace: None,
            authorizer: None,
        }
    }

    pub fn for_workspace(owner: Arc<Owner>, workspace: String) -> Self {
        Self {
            owner,
            workspace: Some(workspace),
            authorizer: None,
        }
    }

    /// Attach a dynamic request-level workspace authorizer enforced on every RPC
    /// (for example, local UDS file-grant and `x-trove-workspace` scoping).
    pub fn with_workspace_authorizer(mut self, authorizer: WorkspaceAuthorizer) -> Self {
        self.authorizer = Some(authorizer);
        self
    }

    pub fn register(self, router: connectrpc::Router) -> connectrpc::Router {
        use wire::CatalogSearchExt;
        Arc::new(self)
            .register(router)
            .with_route_limits(
                SEARCH_PATH,
                Limits::default()
                    .with_max_request_body_size(MAX_QUERY_JSON * 2)
                    .with_max_message_size(MAX_REPLY_JSON * 2)
                    .with_element_memory_limit(MAX_REPLY_JSON * 2),
            )
            .with_route_limits(
                READINESS_PATH,
                Limits::default()
                    .with_max_request_body_size(4096)
                    .with_max_message_size(MAX_READINESS_JSON * 2)
                    .with_element_memory_limit(MAX_READINESS_JSON * 2),
            )
    }

    fn authorize(&self, ctx: &RequestContext, workspace_id: &str) -> Result<(), ConnectError> {
        if ctx.header("x-weft-remote").is_some() || ctx.header("x-weft-pair").is_some() {
            return Err(ConnectError::permission_denied(
                "catalog search requires the target Library endpoint",
            ));
        }
        if workspace_id.is_empty() || workspace_id.len() > 128 || workspace_id.contains('\0') {
            return Err(ConnectError::invalid_argument(
                "invalid catalog search workspace_id",
            ));
        }
        if self
            .workspace
            .as_deref()
            .is_some_and(|space| space != workspace_id)
        {
            return Err(ConnectError::permission_denied(
                "catalog search workspace is not authorized",
            ));
        }
        if let Some(authorizer) = &self.authorizer {
            authorizer(ctx, workspace_id)?;
        }
        Ok(())
    }
}

#[allow(refining_impl_trait)]
impl wire::CatalogSearch for SearchService {
    async fn search(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::Request>,
    ) -> ServiceResult<wire::Page> {
        let request = request.to_owned_message();
        self.authorize(&ctx, &request.workspace_id)?;
        if request.query_json.len() > MAX_QUERY_JSON {
            return Err(ConnectError::resource_exhausted(
                "catalog search request is too large",
            ));
        }
        let query = serde_json::from_slice(&request.query_json)
            .map_err(|_| ConnectError::invalid_argument("invalid catalog search request"))?;
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: request.workspace_id,
        };
        let result = super::search(&self.owner, space, query).await?;
        let page_json = serde_json::to_vec(&result)
            .map_err(|_| ConnectError::internal("catalog search response encoding failed"))?;
        if page_json.len() > MAX_REPLY_JSON {
            return Err(ConnectError::resource_exhausted(
                "catalog search response is too large",
            ));
        }
        Ok(Response::new(wire::Page {
            page_json,
            ..Default::default()
        }))
    }

    async fn readiness(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::ReadinessRequest>,
    ) -> ServiceResult<wire::ReadinessResponse> {
        let request = request.to_owned_message();
        self.authorize(&ctx, &request.workspace_id)?;
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: request.workspace_id,
        };
        let result = super::search_readiness(&self.owner, space).await?;
        let readiness_json = serde_json::to_vec(&result)
            .map_err(|_| ConnectError::internal("catalog search readiness encoding failed"))?;
        if readiness_json.len() > MAX_READINESS_JSON {
            return Err(ConnectError::resource_exhausted(
                "catalog search readiness response is too large",
            ));
        }
        Ok(Response::new(wire::ReadinessResponse {
            readiness_json,
            ..Default::default()
        }))
    }
}

pub(super) async fn search(
    client: &Client,
    space: ItemSpaceKey,
    request: SearchRequest,
) -> Result<SearchPage, ConnectError> {
    let query_json = serde_json::to_vec(&request)
        .map_err(|_| ConnectError::invalid_argument("invalid catalog search request"))?;
    if query_json.len() > MAX_QUERY_JSON {
        return Err(ConnectError::resource_exhausted(
            "catalog search request is too large",
        ));
    }
    let (transport, config) = client.connection().ok_or_else(|| {
        ConnectError::failed_precondition("direct catalog search requires Library::local")
    })?;
    client
        .run(async move {
            let response = wire::CatalogSearchClient::new(
                transport,
                config
                    .with_default_max_message_size(MAX_REPLY_JSON * 2)
                    .with_default_element_memory_limit(MAX_REPLY_JSON * 2),
            )
            .search(wire::Request {
                workspace_id: space.workspace_id,
                query_json,
                ..Default::default()
            })
            .await?
            .into_owned();
            serde_json::from_slice(&response.page_json)
                .map_err(|_| ConnectError::internal("invalid catalog search response"))
        })
        .await
}

pub(crate) async fn readiness(
    client: &Client,
    space: ItemSpaceKey,
) -> Result<SearchReadiness, ConnectError> {
    let (transport, config) = client.connection().ok_or_else(|| {
        ConnectError::failed_precondition("direct catalog search readiness requires Library::local")
    })?;
    client
        .run(async move {
            let response = wire::CatalogSearchClient::new(
                transport,
                config
                    .with_default_max_message_size(MAX_READINESS_JSON * 2)
                    .with_default_element_memory_limit(MAX_READINESS_JSON * 2),
            )
            .readiness(wire::ReadinessRequest {
                workspace_id: space.workspace_id,
                ..Default::default()
            })
            .await?
            .into_owned();
            serde_json::from_slice(&response.readiness_json)
                .map_err(|_| ConnectError::internal("invalid catalog search readiness response"))
        })
        .await
}
