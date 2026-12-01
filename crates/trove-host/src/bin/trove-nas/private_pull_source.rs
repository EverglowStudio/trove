use crate::host_support::{Error, Result, private_file};
use serde::Deserialize;
use std::path::PathBuf;
use trove_management::ManagementStore;
use weft_core::client::Client;

/// A trusted source selected by its Owner identity at account admission.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivatePullSource {
    source_node: String,
    base_url: String,
    trusted_cert_file: PathBuf,
    token_file: PathBuf,
}

impl PrivatePullSource {
    pub fn attach(&self, store: &ManagementStore) -> Result<()> {
        let cert = private_file::text(&self.trusted_cert_file, 64 * 1024, false)?;
        if cert.trim().is_empty() {
            return Err(Error::Invalid(
                "private pull source requires a trusted certificate",
            ));
        }
        let token = private_file::text(&self.token_file, 514, true)?;
        let client = Client::peer(&self.base_url, &cert, &token)?;
        store.attach_private_pull_source(&self.source_node, &client)?;
        Ok(())
    }
}
