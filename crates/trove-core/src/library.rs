//! Typed Item metadata in Trove's fixed application namespace.

pub mod preview;
pub mod remux;

use futures::stream::BoxStream;
use weft_core::{
    ConnectError,
    client::Client,
    items::{ApplyItems, ChildrenWindow, GetItem, ListItems},
};

pub use weft_core::items::{
    Item, ItemBatchReceipt, ItemChildrenAnchor, ItemEdge, ItemEntry, ItemFile, ItemKind, ItemList,
    ItemMutation, ItemMutationResult, ItemOrderTarget, ItemProperties, ItemRef, ItemSpaceKey,
    ItemSpaceState, ItemSummary, ItemVersion,
};

#[cfg(not(target_arch = "wasm32"))]
mod import;
#[cfg(not(target_arch = "wasm32"))]
pub use import::{
    DirectoryImport, IMPORT_BATCH_NODES, ImportBatch, ImportError, ImportPhase, ImportProgress,
    ImportReport, ImportedItem, MAX_DIRECTORY_IMPORT_ITEMS,
};

/// Borrows a Client's lifetime. Metadata works through direct calls, IPC and Connect; native
/// directory import additionally requires the local Owner supplied to Library::local.
pub struct Library {
    client: Client,
    space: ItemSpaceKey,
    #[cfg(not(target_arch = "wasm32"))]
    owner: Option<std::sync::Arc<weft_core::service::Owner>>,
}

impl Library {
    pub fn new(client: Client, workspace_id: impl Into<String>) -> Self {
        Self {
            client,
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: workspace_id.into(),
            },
            #[cfg(not(target_arch = "wasm32"))]
            owner: None,
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn local(
        owner: std::sync::Arc<weft_core::service::Owner>,
        workspace_id: impl Into<String>,
    ) -> Self {
        let mut library = Self::new(Client::direct(owner.clone()), workspace_id);
        library.owner = Some(owner);
        library
    }

    pub fn space(&self) -> ItemSpaceKey {
        self.space.clone()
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
