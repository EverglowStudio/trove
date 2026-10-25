use super::{invalid, types};
use crate::host_support::{Result, private_file};
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiverConfig {
    pub workspace_id: String,
    pub mount_id: String,
    pub expected_nas_node_id: String,
    pub expected_mac_node_id: String,
    pub mac_pair_file: PathBuf,
}

impl ReceiverConfig {
    pub fn validate(&self) -> Result<()> {
        if !types::component(&self.workspace_id)
            || !types::uuid(&self.mount_id)
            || !types::component(&self.expected_nas_node_id)
            || !types::component(&self.expected_mac_node_id)
            || self.expected_mac_node_id == self.expected_nas_node_id
            || !self.mac_pair_file.is_absolute()
        {
            return Err(invalid());
        }
        Ok(())
    }
}

/// Paths only. Never implement Debug for configuration containing secret locations.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MacConfig {
    pub expected_mac_node_id: String,
    pub expected_nas_node_id: String,
    pub listen: SocketAddr,
    pub tls_cert_file: PathBuf,
    pub tls_key_file: PathBuf,
    pub token_file: PathBuf,
}

impl MacConfig {
    pub fn validate(&self) -> Result<()> {
        if !types::component(&self.expected_mac_node_id)
            || !types::component(&self.expected_nas_node_id)
            || self.expected_mac_node_id == self.expected_nas_node_id
            || !self.tls_cert_file.is_absolute()
            || !self.tls_key_file.is_absolute()
            || !self.token_file.is_absolute()
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn lan(&self) -> Result<weft_core::lan::LanConfig> {
        self.validate()?;
        let cert = private_file::read(&self.tls_cert_file, 64 * 1024, false)?;
        let key = private_file::read(&self.tls_key_file, 64 * 1024, true)?;
        let token = private_file::text(&self.token_file, 514, true)?;
        Ok(weft_core::lan::LanConfig::from_pem(&cert, &key, &token)?)
    }
}
