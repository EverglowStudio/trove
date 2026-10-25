//! One explicit HTTPS peer feeds both metadata synchronization and fixed-version read cache. No SelectFile/pre-download.
use crate::host_support::{Error, Result, private_file};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use weft_core::{
    client::Client,
    proto::weft::items::v1::{ItemSpaceKey, PairRequest},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub workspace_id: String,
    pub pairing_id: String,
    pub base_url: String,
    pub trusted_cert_file: PathBuf,
    pub token_file: PathBuf,
}

/// Deliberately no Debug: PairRequest contains persistent bearer credentials.
pub struct Pair {
    request: PairRequest,
    client: Client,
}

impl Pair {
    pub fn read(path: &Path, workspace_id: &str) -> Result<Self> {
        let config: Config = private_file::json(path)?;
        if config.workspace_id != workspace_id
            || workspace_id.is_empty()
            || workspace_id.len() > 128
            || config.pairing_id.is_empty()
        {
            return Err(Error::Invalid(
                "pair and mount must use the same explicit workspace",
            ));
        }
        let certificate = private_file::text(&config.trusted_cert_file, 64 * 1024, false)?;
        if certificate.is_empty() {
            return Err(Error::Invalid(
                "an explicit trusted certificate is required",
            ));
        }
        let token = private_file::text(&config.token_file, 514, true)?;
        let token = token
            .strip_suffix("\r\n")
            .or_else(|| token.strip_suffix('\n'))
            .unwrap_or(&token)
            .to_owned();
        let client = Client::peer(&config.base_url, &certificate, &token)?;
        Ok(Self {
            request: PairRequest {
                scope: Some(ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: config.workspace_id,
                    ..Default::default()
                })
                .into(),
                pairing_id: config.pairing_id,
                base_url: config.base_url,
                trusted_cert_pem: certificate,
                bearer_token: token,
                enabled: true,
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
