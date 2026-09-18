//! Minimal Trove document sessions backed by the shared Weft runtime.

pub mod library;

use std::sync::Arc;
use weft_core::client::Client;
use weft_ui::documents::DocumentUiSession;

pub use weft_ui::{
    UiError, UiPhase,
    documents::{
        DocumentAck, DocumentKey, DocumentPeerVersion, DocumentSnapshot, DocumentUiOutcome,
        DocumentUiState,
    },
};

/// A document session in the fixed `trove` application namespace.
///
/// The session borrows the client's lifetime. Closing or dropping it only cancels
/// its own work; the caller remains responsible for closing the client.
pub struct DocumentSession {
    inner: Arc<DocumentUiSession>,
}

impl DocumentSession {
    pub async fn create(
        client: Client,
        workspace_id: String,
        document_id: String,
    ) -> Result<Self, UiError> {
        Ok(Self {
            inner: DocumentUiSession::create(
                client,
                DocumentKey {
                    app_id: "trove".into(),
                    workspace_id,
                    document_id,
                    ..Default::default()
                },
            )
            .await?,
        })
    }

    /// Independent, coalescing snapshots that do not borrow or keep this session alive.
    /// The stream is Send on native targets and local on WASM.
    pub fn states(&self) -> impl futures::Stream<Item = DocumentUiState> + use<> {
        self.inner.states()
    }

    /// Edit against the session's observed version; identical retries retain their original version.
    pub async fn edit(
        &self,
        command_id: String,
        title: String,
        text: String,
    ) -> Result<(), UiError> {
        self.inner.edit(command_id, title, text).await
    }

    /// Submit a draft against its starting version, preserving shared conflict handling.
    pub async fn edit_expected(
        &self,
        command_id: String,
        expected_version: Vec<DocumentPeerVersion>,
        title: String,
        text: String,
    ) -> Result<(), UiError> {
        self.inner
            .edit_expected(command_id, expected_version, title, text)
            .await
    }

    /// Idempotently cancel and drain this session without closing the borrowed client.
    pub async fn close(&self) -> Result<(), UiError> {
        self.inner.close().await
    }
}
