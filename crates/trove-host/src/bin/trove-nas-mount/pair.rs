//! One explicit HTTPS peer feeds both metadata synchronization and fixed-version read cache. No SelectFile/pre-download.
use crate::host_support::{Result, peer};
use std::path::Path;
use weft_core::{
    client::Client,
    proto::weft::items::v1::{ItemSpaceKey, PairRequest},
};

/// Deliberately no Debug: PairRequest contains persistent bearer credentials.
pub struct Pair {
    request: PairRequest,
    client: Client,
}

impl Pair {
    pub fn read(path: &Path, workspace_id: &str) -> Result<Self> {
        let record = peer::read(path, workspace_id)?;
        let client = peer::client(&record)?;
        Ok(Self {
            request: PairRequest {
                scope: Some(ItemSpaceKey {
                    app_id: record.app_id,
                    workspace_id: record.workspace_id,
                    ..Default::default()
                })
                .into(),
                pairing_id: record.id,
                base_url: record.base_url,
                trusted_cert_pem: record.trusted_cert_pem,
                bearer_token: record.bearer_token,
                enabled: record.enabled,
                ssh_loopback: false,
                ..Default::default()
            },
            client,
        })
    }

    pub async fn save(&self, owner: &std::sync::Arc<weft_core::service::Owner>) -> Result<()> {
        owner.item_pair(self.request.clone()).await?;
        Ok(())
    }
    pub fn client(&self) -> Client {
        self.client.clone()
    }
    pub fn pairing_id(&self) -> &str {
        &self.request.pairing_id
    }
    pub async fn close(&self) {
        self.client().close().await;
    }
}
