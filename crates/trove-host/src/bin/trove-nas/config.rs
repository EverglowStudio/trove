use crate::host_support::{Error, Result, private_file};
#[path = "execution.rs"]
pub mod execution;
#[path = "volume.rs"]
pub mod volume;
use serde::Deserialize;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

/// Only file paths carry secrets. Deliberately has no Debug implementation.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub workspace_id: String,
    pub data_root: PathBuf,
    pub database_url_file: PathBuf,
    pub listen: SocketAddr,
    pub health_listen: SocketAddr,
    pub volume: volume::Volume,
    pub plugins_file: Option<PathBuf>,
    pub tls_cert_file: PathBuf,
    pub tls_key_file: PathBuf,
    pub token_file: PathBuf,
    pub management_token_file: Option<PathBuf>,
    #[serde(default, deserialize_with = "provider_capacity")]
    pub provider_capacity: weft_ingest::ProviderCapacity,
    pub staging_bytes: u64,
    pub log_filter: String,
    pub routes: Option<Routes>,
    pub retention: Option<super::retention::Config>,
    pub execution: Option<execution::Config>,
    pub writeback: Option<crate::writeback::config::ReceiverConfig>,
}

/// TLS and optional Management authority validated from one Library token load.
pub struct Lan {
    pub config: weft_core::lan::LanConfig,
    pub management_authorizer: Option<trove_management::rpc::Authorizer>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Routes {
    pub mihomo_archive: PathBuf,
    pub controller: SocketAddr,
}

fn provider_capacity<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> std::result::Result<weft_ingest::ProviderCapacity, D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Limits {
        global: usize,
        per_provider: usize,
    }
    let limits = Limits::deserialize(decoder)?;
    weft_ingest::ProviderCapacity::new(limits.global, limits.per_provider)
        .map_err(serde::de::Error::custom)
}

impl Config {
    pub fn read(path: &Path) -> Result<Self> {
        let config: Self = private_file::json(path)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        weft_core::peer::PeerScope {
            app_id: "trove".into(),
            workspace_id: self.workspace_id.clone(),
        }
        .validate()
        .map_err(|_| Error::Invalid("invalid NAS peer scope"))?;
        for path in [
            &self.data_root,
            &self.database_url_file,
            &self.tls_cert_file,
            &self.tls_key_file,
            &self.token_file,
        ] {
            if !path.is_absolute() {
                return Err(Error::Invalid("role paths must be absolute"));
            }
        }
        if let Some(path) = &self.management_token_file
            && (!path.is_absolute() || path == &self.token_file)
        {
            return Err(Error::Invalid(
                "management token requires a separate absolute file path",
            ));
        }
        if !self.health_listen.ip().is_loopback() || self.volume.id.is_nil() {
            return Err(Error::Invalid(
                "NAS requires a loopback health listener and a reserved volume",
            ));
        }
        if self
            .plugins_file
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            return Err(Error::Invalid("NAS plugin manifest path must be absolute"));
        }
        if self.staging_bytes == 0 || self.staging_bytes > i64::MAX as u64 {
            return Err(Error::Invalid("invalid staging budget"));
        }
        if let Some(routes) = &self.routes
            && (!routes.mihomo_archive.is_absolute()
                || !routes.controller.ip().is_loopback()
                || routes.controller.port() == 0)
        {
            return Err(Error::Invalid(
                "verified archive and loopback route controller required",
            ));
        }
        if let Some(retention) = &self.retention {
            retention.validate(&self.workspace_id)?;
        }
        if let Some(execution) = &self.execution {
            execution.validate(&self.workspace_id)?;
        }
        if let Some(writeback) = &self.writeback {
            writeback.validate()?;
            if writeback.workspace_id != self.workspace_id {
                return Err(Error::Invalid("writeback and NAS peer scopes differ"));
            }
        }
        Ok(())
    }

    pub fn database_url(&self) -> Result<String> {
        let url = private_file::text(&self.database_url_file, 16 * 1024, true)?;
        let url = url
            .strip_suffix("\r\n")
            .or_else(|| url.strip_suffix('\n'))
            .unwrap_or(&url);
        if !(url.starts_with("postgres://") || url.starts_with("postgresql://"))
            || url.contains(['\r', '\n', '\0'])
        {
            return Err(Error::Invalid("a PostgreSQL URL file is required"));
        }
        Ok(url.to_owned())
    }

    pub fn lan(&self) -> Result<(Lan, trove_management::rpc::Authorizer)> {
        let cert = private_file::read(&self.tls_cert_file, 64 * 1024, false)?;
        let key = private_file::read(&self.tls_key_file, 64 * 1024, true)?;
        let token = private_file::text(&self.token_file, 514, true)?;
        let lan = weft_core::lan::LanConfig::from_pem(&cert, &key, &token)?;
        let management_authorizer = self
            .management_token_file
            .as_ref()
            .map(|path| {
                let secret = private_file::text(path, 514, true)?;
                super::transport::management_authorizer(&secret, &token)
            })
            .transpose()?;
        // Private account RPCs and optional controls share this same token load.
        // A transport bearer alone does not grant access to account data.
        let authorize = super::retention::authorizer(&token);
        Ok((
            Lan {
                config: lan,
                management_authorizer,
            },
            authorize,
        ))
    }

    pub fn ingest(&self) -> weft_ingest::Config {
        weft_ingest::Config {
            provider_capacity: self.provider_capacity,
            lease_ms: 30_000,
            call_timeout: Duration::from_secs(3600),
            max_staging_bytes: self.staging_bytes,
        }
    }
}
