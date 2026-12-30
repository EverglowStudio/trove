//! Item document sessions backed by the shared Weft runtime.

pub mod command_journal;
pub mod library;
pub mod scoped_calls;

/// Generate a bearer capability with 256 independent bits from the operating system.
#[cfg(unix)]
pub fn capability_token() -> std::io::Result<String> {
    let mut bytes = [0; 32];
    getrandom::getrandom(&mut bytes)
        .map_err(|_| std::io::Error::other("OS randomness unavailable"))?;
    Ok(hex::encode(bytes))
}

#[cfg(all(test, unix))]
#[test]
fn capabilities_are_independent_256_bit_lowercase_hex_secrets() {
    let first = capability_token().unwrap();
    let second = capability_token().unwrap();
    for value in [&first, &second] {
        assert_eq!(value.len(), 64);
        assert!(
            value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
    }
    assert_ne!(first, second);
}

use std::sync::Arc;
use weft_core::{
    client::Client,
    items::{ApplyItems, ItemContentKind, ItemMutation},
};
use weft_ui::documents::ItemDocumentSession as SharedItemDocumentSession;

pub use weft_core::items::{
    ItemBatchReceipt, ItemBodyAvailability, ItemBodyKey, ItemBodyMutationResult, ItemBodySnapshot,
    ItemBodyState, ItemMutationResult, ItemPeerVersion, ItemSnapshot, ItemSpaceKey, ItemVersion,
};
pub use weft_ui::{
    UiError, UiPhase,
    documents::{ItemDocumentSaveState, ItemDocumentUiOutcome, ItemDocumentUiState},
};

/// The canonical Item identity and the original durable creation receipt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedDocument {
    pub key: ItemBodyKey,
    pub receipt: ItemBatchReceipt,
}

/// Explicitly create a document Item and its empty, independently stored body.
///
/// Reusing the same command and title returns the original Item and a duplicate receipt.
/// Creation does not open a session or select the body for local synchronization.
pub async fn create_document(
    client: Client,
    workspace_id: String,
    command_id: String,
    title: String,
) -> Result<CreatedDocument, UiError> {
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id,
    };
    let mut result = client
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id,
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "document".into(),
                kind: ItemContentKind::Text,
                types: vec!["trove:document".into()],
                title,
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .map_err(UiError::write)?;
    if !result.receipt.durable || !result.receipt.applied {
        return Err(UiError::unknown(
            "document creation was not durably acknowledged",
        ));
    }
    // The platform generates canonical Graph IDs. Resolve the temporary reference in Rust,
    // preserving the original command for an explicit retry if its response is incomplete.
    let item_id = result
        .created_items
        .remove("document")
        .filter(|id| !id.is_empty())
        .ok_or_else(|| UiError::unknown("document creation receipt has no Item ID"))?;
    Ok(CreatedDocument {
        key: ItemBodyKey { space, item_id },
        receipt: result.receipt,
    })
}

/// An existing document Item in the fixed `trove` application namespace.
///
/// The session borrows the client's lifetime. Closing or dropping it only cancels
/// its own work; the caller remains responsible for closing the client.
pub struct ItemDocumentSession {
    inner: Arc<SharedItemDocumentSession>,
}

impl ItemDocumentSession {
    /// Observe and edit an existing Item without changing body selection, including remotely.
    /// This never creates a document or resolves a title to an ID.
    pub async fn open(
        client: Client,
        workspace_id: String,
        item_id: String,
    ) -> Result<Self, UiError> {
        Ok(Self {
            inner: SharedItemDocumentSession::open(
                client,
                ItemBodyKey {
                    space: ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id,
                    },
                    item_id,
                },
            )
            .await?,
        })
    }

    /// Select the body on the addressed local Owner, then observe and edit the existing Item.
    /// Remote selection errors are propagated; selection persists after this session closes.
    pub async fn open_selected(
        client: Client,
        workspace_id: String,
        item_id: String,
    ) -> Result<Self, UiError> {
        Ok(Self {
            inner: SharedItemDocumentSession::open_selected(
                client,
                ItemBodyKey {
                    space: ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id,
                    },
                    item_id,
                },
            )
            .await?,
        })
    }

    /// Independent, coalescing snapshots that do not borrow or keep this session alive.
    /// The stream is Send on native targets and local on WASM.
    pub fn states(&self) -> impl futures::Stream<Item = ItemDocumentUiState> + use<> {
        self.inner.states()
    }

    /// Content revisions for displays. Connection heartbeats stay on states().
    pub fn changes(&self) -> impl futures::Stream<Item = ItemDocumentUiState> + use<> {
        self.inner.changes()
    }

    /// Save against the observed organization version; identical retries retain their version.
    pub async fn save_title(
        &self,
        command_id: String,
        title: String,
    ) -> Result<ItemMutationResult, UiError> {
        self.inner.save_title(command_id, title).await
    }

    /// Submit a title draft against its starting organization version.
    pub async fn save_title_expected(
        &self,
        command_id: String,
        expected_version: ItemVersion,
        title: String,
    ) -> Result<ItemMutationResult, UiError> {
        self.inner
            .save_title_expected(command_id, expected_version, title)
            .await
    }

    /// Save against the observed body version, independently of title commands and outcomes.
    pub async fn save_body(
        &self,
        command_id: String,
        text: String,
    ) -> Result<ItemBodyMutationResult, UiError> {
        self.inner.save_body(command_id, text).await
    }

    /// Submit a body draft against its starting body version.
    pub async fn save_body_expected(
        &self,
        command_id: String,
        expected_version: ItemVersion,
        text: String,
    ) -> Result<ItemBodyMutationResult, UiError> {
        self.inner
            .save_body_expected(command_id, expected_version, text)
            .await
    }

    /// Idempotently cancel and drain this session without closing the borrowed client.
    pub async fn close(&self) -> Result<(), UiError> {
        self.inner.close().await
    }
}
