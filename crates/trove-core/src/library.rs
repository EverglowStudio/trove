//! Typed Item metadata in Trove's fixed application namespace.

pub mod catalog;
pub mod media;
pub mod preview;
pub mod remux;
pub mod views;

use futures::stream::BoxStream;
use weft_core::{
    ConnectError,
    client::Client,
    items::{
        ApplyItemIntent, ApplyItems, ChildrenWindow, GetItem, ItemChangeSummaryPageRequest,
        ListItems, PageItemSchemaIssues, PageItems, QueryItemIntent, QueryItemPage, QueryItems,
    },
};

pub use weft_core::items::{
    Item, ItemAppliedChange, ItemBatchReceipt, ItemChangePage, ItemChangeSummary,
    ItemChangeSummaryPageResponse, ItemChildrenAnchor, ItemCommandIntent, ItemContentKind,
    ItemEdge, ItemEdgePredicate, ItemEntry, ItemFile, ItemFilter, ItemIntentResult, ItemList,
    ItemMutation, ItemMutationResult, ItemOrderTarget, ItemPredicate, ItemProperties,
    ItemPropertyEntry, ItemPropertyFilter, ItemPropertyOperator, ItemPropertyOwner,
    ItemPropertyReadValue, ItemPropertyState, ItemQuery, ItemQueryDepth, ItemQueryOrder,
    ItemQueryPage, ItemQueryPageRequest, ItemQueryScope, ItemReadVersion, ItemRef,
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
        Self::local_with_client(Client::direct(owner.clone()), owner, workspace_id)
    }

    pub(crate) fn local_with_client(
        client: Client,
        owner: std::sync::Arc<weft_core::service::Owner>,
        workspace_id: impl Into<String>,
    ) -> Self {
        let mut library = Self::new(client, workspace_id);
        library.search_owner = Some(owner);
        library
    }

    pub(crate) fn local_owner(&self) -> Option<&std::sync::Arc<weft_core::service::Owner>> {
        self.search_owner.as_ref()
    }

    /// Store-side view query client sharing this library's connection and workspace.
    pub fn view_query_client(&self) -> views::ViewQueryClient {
        views::ViewQueryClient::from_library(self)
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

    /// Apply mutations bound to a caller-supplied business intent and public outcome bytes.
    /// Even an empty mutation plan records a durable receipt under `command_id` so replays and
    /// post-disconnect receipt checks reconcile authoritatively.
    pub async fn apply_intent(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        mutations: Vec<ItemMutation>,
        intent: ItemCommandIntent,
        outcome: Vec<u8>,
    ) -> Result<ItemIntentResult, ConnectError> {
        self.client
            .item_apply_intent(ApplyItemIntent {
                command: ApplyItems {
                    space: self.space(),
                    command_id,
                    expected_version,
                    mutations,
                },
                intent,
                outcome,
            })
            .await
    }

    /// Query whether `command_id` has durably applied for `intent` in a read snapshot.
    /// Returns `Ok(None)` when not applied, `Ok(Some(_))` when durably applied, or an error
    /// (`ErrorCode::Aborted`) if `command_id` was bound to a conflicting intent.
    pub async fn command_intent_receipt(
        &self,
        command_id: String,
        intent: ItemCommandIntent,
    ) -> Result<Option<ItemIntentResult>, ConnectError> {
        self.client
            .item_replay_intent(QueryItemIntent {
                space: self.space(),
                command_id,
                intent,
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

    /// Read committed change-log entries after `after` (bound to `epoch` when nonzero).
    pub async fn changes(
        &self,
        epoch: Option<String>,
        after: u64,
        limit: u32,
    ) -> Result<ItemChangePage, ConnectError> {
        self.client
            .item_changes(PageItems {
                space: self.space(),
                epoch,
                after,
                limit,
            })
            .await
    }

    /// Read one bounded, version-checked change summary page covering `(from, expected]`
    /// through `through_change_head` (defaulting to `expected.change_head`), working
    /// identically over direct `Owner` and remote/UDS Connect RPCs.
    pub async fn change_summary_page(
        &self,
        from: ItemReadVersion,
        expected: ItemReadVersion,
        through_change_head: Option<u64>,
        include_multi: bool,
        skip_property_only_commits: bool,
    ) -> Result<ItemChangeSummaryPageResponse, ConnectError> {
        self.client
            .item_change_summary_page(ItemChangeSummaryPageRequest {
                space: self.space(),
                from,
                expected,
                through_change_head,
                include_multi,
                skip_property_only_commits,
            })
            .await
    }

    /// Read a merged, checked `ItemChangeSummary` covering `(from, expected]` on the
    /// store-holding `Owner`. Returns `Ok(None)` when no local `Owner` is attached, the
    /// epoch changed, history was compacted, or the change window exceeds `max_touched_ids`.
    pub(crate) async fn change_summary_since(
        &self,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
        max_pages: usize,
        max_touched_ids: usize,
    ) -> Result<Option<ItemChangeSummary>, ConnectError> {
        let Some(owner) = self.search_owner.as_ref() else {
            return Ok(None);
        };
        if from == expected {
            return Ok(Some(ItemChangeSummary::default()));
        }
        if from.epoch != expected.epoch || from.change_head > expected.change_head {
            return Ok(None);
        }
        let space = self.space();
        let from_ver = from.clone();
        let expected_ver = expected.clone();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let mut cursor = from_ver;
                    let mut merged = ItemChangeSummary::default();
                    let mut pages = 0usize;
                    while cursor != expected_ver {
                        if pages >= max_pages {
                            return Ok(None);
                        }
                        pages += 1;
                        let page = store
                            .item_change_summary_window_through_filtered(
                                &space,
                                &cursor,
                                &expected_ver,
                                expected_ver.change_head,
                                |_| true,
                            )
                            .await
                            .map_err(|err| match err {
                                weft_core::items::ItemError::StaleVersion => ConnectError::aborted(
                                    "library version changed while reading change summary",
                                ),
                                _ => ConnectError::internal("failed to read item change summary"),
                            })?;
                        let Some(page) = page else {
                            return Ok(None);
                        };
                        if page.through.change_head <= cursor.change_head {
                            return Ok(None);
                        }
                        let s = *page.summary;
                        if s.definitions_changed
                            || s.items_overflow
                            || s.edges_overflow
                            || s.sets_overflow
                        {
                            return Ok(None);
                        }
                        merged.touched_types.extend(s.touched_types);
                        merged.membership_types.extend(s.membership_types);
                        merged
                            .removed_membership_types
                            .extend(s.removed_membership_types);
                        merged.removed_membership_types_unknown |=
                            s.removed_membership_types_unknown;
                        merged.untyped_membership |= s.untyped_membership;
                        merged.lifecycle_membership |= s.lifecycle_membership;
                        merged.title_types.extend(s.title_types);
                        merged.untyped_titles |= s.untyped_titles;
                        merged.properties.extend(s.properties);
                        merged.property_paths.extend(s.property_paths);
                        merged.relations.extend(s.relations);
                        merged.files_changed |= s.files_changed;
                        merged.touched_item_ids.extend(s.touched_item_ids);
                        merged.created_item_ids.extend(s.created_item_ids);
                        merged.membership_item_ids.extend(s.membership_item_ids);
                        merged.title_item_ids.extend(s.title_item_ids);
                        merged.untyped_item_ids.extend(s.untyped_item_ids);
                        merged.file_item_ids.extend(s.file_item_ids);
                        merged.edge_endpoint_ids.extend(s.edge_endpoint_ids);
                        merged.existing_edges_changed |= s.existing_edges_changed;
                        merged.edge_reparented |= s.edge_reparented;
                        merged.added_edges.extend(s.added_edges);
                        if merged.touched_item_ids.len() + merged.edge_endpoint_ids.len()
                            > max_touched_ids
                        {
                            return Ok(None);
                        }
                        cursor = page.through;
                    }
                    Ok(Some(merged))
                })
            })
            .await
    }

    /// Typed, owned space snapshots; consumers query affected pages instead of expanding all paths.
    pub fn watch(&self) -> BoxStream<'static, Result<ItemSpaceState, ConnectError>> {
        self.client.item_watch(self.space())
    }
}
