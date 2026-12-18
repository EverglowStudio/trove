//! Typed Item metadata in Trove's fixed application namespace.

pub mod catalog;
pub mod preview;
pub mod remux;
pub mod views;

use futures::stream::BoxStream;
use weft_core::{
    ConnectError,
    client::Client,
    items::{
        ApplyItems, ChildrenWindow, GetItem, ListItems, PageItemSchemaIssues, QueryItemPage,
        QueryItems,
    },
};

pub use weft_core::items::{
    Item, ItemBatchReceipt, ItemChildrenAnchor, ItemContentKind, ItemEdge, ItemEdgePredicate,
    ItemEntry, ItemFile, ItemFilter, ItemList, ItemMutation, ItemMutationResult, ItemOrderTarget,
    ItemPredicate, ItemProperties, ItemPropertyEntry, ItemPropertyFilter, ItemPropertyOperator,
    ItemPropertyOwner, ItemPropertyReadValue, ItemPropertyState, ItemQuery, ItemQueryDepth,
    ItemQueryOrder, ItemQueryPage, ItemQueryPageRequest, ItemQueryScope, ItemReadVersion, ItemRef,
    ItemRelationDirection, ItemRelationFilter, ItemRelationMatch, ItemScalar, ItemSchemaIssueList,
    ItemSortDirection, ItemSpaceKey, ItemSpaceState, ItemSummary, ItemVersion,
    MAX_ITEM_QUERY_PAGE_BYTES,
};

/// Borrows a Client's lifetime. Metadata works through direct calls, IPC and Connect.
/// Durable file imports belong to Management and the shared ingest runtime.
pub struct Library {
    client: Client,
    space: ItemSpaceKey,
    search_owner: Option<std::sync::Arc<weft_core::service::Owner>>,
}

impl Library {
    pub fn new(client: Client, workspace_id: impl Into<String>) -> Self {
        Self {
            client,
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: workspace_id.into(),
            },
            search_owner: None,
        }
    }

    /// Use an existing local Owner for direct metadata calls without owning its shutdown.
    pub fn local(
        owner: std::sync::Arc<weft_core::service::Owner>,
        workspace_id: impl Into<String>,
    ) -> Self {
        let mut library = Self::new(Client::direct(owner.clone()), workspace_id);
        library.search_owner = Some(owner);
        library
    }

    pub fn space(&self) -> ItemSpaceKey {
        self.space.clone()
    }

    /// Public catalog metadata over this library's existing Client and lifetime.
    pub fn catalog(&self) -> catalog::Catalog<'_> {
        catalog::Catalog::new(self)
    }

    /// Query catalog search readiness explicitly over the remote / UDS Connect RPC
    /// (`trove.library.search.v1.CatalogSearch/Readiness`).
    pub async fn search_readiness_remote(
        &self,
    ) -> Result<catalog::search::SearchReadiness, ConnectError> {
        #[cfg(not(target_arch = "wasm32"))]
        return catalog::search::rpc::readiness(&self.client, self.space()).await;
        #[cfg(target_arch = "wasm32")]
        Err(ConnectError::unimplemented(
            "remote catalog search readiness is unavailable on wasm32",
        ))
    }

    /// Match the canonical Boolean predicate and ordered keys in SQL before paging.
    /// Children/Parents expose individual assertions; ScopeEdge filters that same edge.
    pub async fn query(
        &self,
        query: ItemQuery,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        self.client
            .item_query(QueryItems {
                space: self.space(),
                query,
                after,
                limit,
            })
            .await
    }

    /// Read one current All/Reachable page with selected properties and an exact total.
    pub async fn query_page(
        &self,
        request: ItemQueryPageRequest,
    ) -> Result<ItemQueryPage, ConnectError> {
        self.client
            .item_query_page(QueryItemPage {
                space: self.space(),
                request,
            })
            .await
    }

    /// Read converged schema issues without hiding the underlying graph facts.
    pub async fn schema_issues(
        &self,
        after: String,
        limit: u32,
    ) -> Result<ItemSchemaIssueList, ConnectError> {
        self.client
            .item_schema_issues(PageItemSchemaIssues {
                space: self.space(),
                after,
                limit,
            })
            .await
    }

    /// Create or edit folders, documents, files and graph edges using the shared typed contract.
    /// Link adds another parent without replacing existing edges or materializing paths.
    pub async fn apply(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        mutations: Vec<ItemMutation>,
    ) -> Result<ItemMutationResult, ConnectError> {
        self.client
            .item_apply(ApplyItems {
                space: self.space(),
                command_id,
                expected_version,
                mutations,
            })
            .await
    }

    pub async fn get(&self, item_id: String) -> Result<Item, ConnectError> {
        self.client
            .item_get(GetItem {
                space: self.space(),
                item_id,
            })
            .await
    }

    /// None lists roots. Cursors belong to this exact query; this never recursively expands a graph.
    pub async fn children(
        &self,
        parent: Option<String>,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        self.client
            .item_children(ListItems {
                space: self.space(),
                item_id: parent,
                after,
                limit,
            })
            .await
    }

    /// Re-read from the exact live root or Entry identity, including the anchor.
    /// Directory consumers use 64 rows; the shared limit is 1..=128.
    pub async fn children_window(
        &self,
        anchor: ItemChildrenAnchor,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        self.client
            .item_children_window(ChildrenWindow {
                space: self.space(),
                anchor,
                limit,
            })
            .await
    }

    pub async fn parents(
        &self,
        item_id: String,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        self.client
            .item_parents(ListItems {
                space: self.space(),
                item_id: Some(item_id),
                after,
                limit,
            })
            .await
    }

    pub async fn state(&self) -> Result<ItemSpaceState, ConnectError> {
        self.client.item_state(self.space()).await
    }

    /// Typed, owned space snapshots; consumers query affected pages instead of expanding all paths.
    pub fn watch(&self) -> BoxStream<'static, Result<ItemSpaceState, ConnectError>> {
        self.client.item_watch(self.space())
    }
}
