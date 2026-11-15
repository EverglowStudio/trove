//! An explicitly scoped HTTPS client. Reading this file never contacts or saves a peer.
use super::{Error, Result, private_file};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use weft_core::client::Client;
use weft_storage::pairings::{PairingRecord, PairingRoute};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    workspace_id: String,
    pairing_id: String,
    base_url: String,
    trusted_cert_file: PathBuf,
    token_file: PathBuf,
}

pub fn read(path: &Path, workspace_id: &str) -> Result<PairingRecord> {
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
    Ok(PairingRecord {
        id: config.pairing_id,
        app_id: "trove".into(),
        workspace_id: config.workspace_id,
        base_url: config.base_url,
        trusted_cert_pem: certificate,
        bearer_token: token
            .strip_suffix("\r\n")
            .or_else(|| token.strip_suffix('\n'))
            .unwrap_or(&token)
            .to_owned(),
        route: PairingRoute::Https,
        enabled: true,
    })
}

pub fn client(record: &PairingRecord) -> Result<Client> {
    Ok(Client::peer(
        &record.base_url,
        &record.trusted_cert_pem,
        &record.bearer_token,
    )?)
}
