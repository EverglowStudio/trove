use crate::host_support::{Error, Result, private_file};
#[path = "execution.rs"]
pub mod execution;
#[path = "private_pull_source.rs"]
pub mod private_pull_source;
#[path = "volume.rs"]
pub mod volume;
use serde::Deserialize;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};
use subtle::ConstantTimeEq;

// A provider may queue for one hour before a one-hour active transfer.
// Both the owner and the executor must cover that single bounded wait.
pub(super) const PROVIDER_CALL_TIMEOUT: Duration = Duration::from_secs(2 * 60 * 60);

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
    pub subscription_pull: Option<SubscriptionPull>,
    #[serde(default)]
    pub private_pull_sources: Vec<private_pull_source::PrivatePullSource>,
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
    pub account_pull_issuer: Option<super::transport::issuer::Config>,
    /// Optional host-authorized legacy import shell provider slugs for controlled promotion.
    #[serde(default)]
    pub legacy_import_shells: Vec<String>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionPull {
    pub mac_node_id: String,
    pub mac_pair_file: PathBuf,
    pub token_file: PathBuf,
}

pub(super) struct PullPeer {
    pub node: String,
    pub token: String,
    pub client: weft_core::client::Client,
}

/// TLS and optional Management authority validated from one Library token load.
pub struct Lan {
    pub config: weft_core::lan::LanConfig,
    pub(super) library_token: std::sync::Arc<str>,
    pub(super) file_http_signing_key: [u8; 32],
    pub management_authorizer: Option<trove_management::rpc::Authorizer>,
    pub(super) pull: Option<PullPeer>,
    pub(super) account_pull_issuer: Option<super::transport::issuer::Endpoint>,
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
        if let Some(pull) = &self.subscription_pull
            && (pull.mac_node_id.is_empty()
                || pull.mac_node_id.len() > 256
                || !pull.mac_pair_file.is_absolute()
                || !pull.token_file.is_absolute())
        {
            return Err(Error::Invalid(
                "invalid NAS subscription pull configuration",
            ));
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
        if let Some(issuer) = &self.account_pull_issuer {
            issuer.validate()?;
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
        let _ = self.promotion_policy()?;
        Ok(())
    }

    pub fn promotion_policy(&self) -> Result<trove_management::PromotionSourcePolicy> {
        let mut policy = trove_management::PromotionSourcePolicy::standard();
        for slug in &self.legacy_import_shells {
            policy = policy
                .with_legacy_import_shell(slug)
                .map_err(|_| Error::Invalid("invalid legacy_import_shells provider slug"))?;
        }
        Ok(policy)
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

    #[allow(dead_code)]
    pub fn read_tls_pem(&self) -> Result<(Vec<u8>, Vec<u8>)> {
        let cert = private_file::read(&self.tls_cert_file, 64 * 1024, false)?;
        let key = private_file::read(&self.tls_key_file, 64 * 1024, true)?;
        Ok((cert, key))
    }

    pub fn lan(&self) -> Result<(Lan, trove_management::rpc::Authorizer)> {
        let cert = private_file::read(&self.tls_cert_file, 64 * 1024, false)?;
        let key = private_file::read(&self.tls_key_file, 64 * 1024, true)?;
        let token = private_file::text(&self.token_file, 514, true)?;
        let lan = weft_core::lan::LanConfig::from_pem(&cert, &key, &token)?;
        let normalized_token: std::sync::Arc<str> = token
            .strip_suffix("\r\n")
            .or_else(|| token.strip_suffix('\n'))
            .unwrap_or(&token)
            .into();
        let management_token = self
            .management_token_file
            .as_ref()
            .map(|path| private_file::text(path, 514, true))
            .transpose()?;
        let management_authorizer = management_token
            .as_deref()
            .map(|secret| super::transport::management_authorizer(secret, &token))
            .transpose()?;
        let pull = self
            .subscription_pull
            .as_ref()
            .map(|pull| -> Result<PullPeer> {
                use std::os::unix::fs::PermissionsExt;
                let permissions = std::fs::symlink_metadata(&pull.token_file)
                    .map_err(|e| Error::io("inspect subscription pull token", e))?
                    .permissions();
                if permissions.mode() & 0o7777 != 0o600 {
                    return Err(Error::Invalid(
                        "subscription pull token must have mode 0600",
                    ));
                }
                let secret = private_file::text(&pull.token_file, 514, true)?;
                weft_core::lan::AccessConfig::new(&secret)?;
                let distinct = |other: &str| {
                    !bool::from(
                        secret
                            .trim_end_matches(['\r', '\n'])
                            .as_bytes()
                            .ct_eq(other.trim_end_matches(['\r', '\n']).as_bytes()),
                    )
                };
                if !distinct(&token) || management_token.as_deref().is_some_and(|t| !distinct(t)) {
                    return Err(Error::Invalid(
                        "subscription pull requires a distinct worker token",
                    ));
                }
                let peer =
                    crate::host_support::peer::read(&pull.mac_pair_file, &self.workspace_id)?;
                Ok(PullPeer {
                    node: pull.mac_node_id.clone(),
                    token: secret,
                    client: crate::host_support::peer::client(&peer)?,
                })
            })
            .transpose()?;
        // Private account RPCs and optional controls share this same token load.
        // A transport bearer alone does not grant access to account data.
        let authorize = super::retention::authorizer(&token);
        let account_pull_issuer = self
            .account_pull_issuer
            .as_ref()
            .map(|issuer| {
                issuer.load(
                    &cert,
                    &key,
                    &token,
                    management_token.as_deref(),
                    pull.as_ref().map(|peer| peer.token.as_str()),
                )
            })
            .transpose()?;
        let file_http_signing_key = self.derive_file_http_signing_key(&key)?;
        Ok((
            Lan {
                config: lan,
                library_token: normalized_token,
                file_http_signing_key,
                management_authorizer,
                pull,
                account_pull_issuer,
            },
            authorize,
        ))
    }

    /// Derive a server-only 32-byte FileHttp capability signing key from private
    /// server-only secrets (never `library_token`, which LAN clients possess).
    /// Both Host A and Host B share the exact same key so Host-A tickets remain
    /// valid across cutover while LAN clients cannot forge capability tickets.
    fn derive_file_http_signing_key(&self, tls_key_pem: &[u8]) -> Result<[u8; 32]> {
        if let Some(parent) = self.tls_key_file.parent() {
            let dedicated = parent.join("file-http.key");
            match std::fs::symlink_metadata(&dedicated) {
                Ok(_) => {
                    let raw = private_file::read(&dedicated, 4096, true)?;
                    if raw.len() < 32 {
                        return Err(Error::Invalid(
                            "file-http.key must contain at least 32 private bytes",
                        ));
                    }
                    return Ok(blake3::derive_key("trove.nas.file_http.v1", &raw));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(Error::io("inspect file-http.key", error)),
            }
        }
        let mut material = Vec::with_capacity(tls_key_pem.len() + 128);
        match std::fs::symlink_metadata(&self.database_url_file) {
            Ok(_) => {
                let database_url = self.database_url()?;
                material.extend_from_slice(database_url.as_bytes());
                material.push(0);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(Error::io("inspect PostgreSQL URL file", error)),
        }
        material.extend_from_slice(tls_key_pem);
        Ok(blake3::derive_key("trove.nas.file_http.v1", &material))
    }

    pub fn ingest(&self) -> weft_ingest::Config {
        weft_ingest::Config {
            provider_capacity: self.provider_capacity,
            lease_ms: 30_000,
            call_timeout: PROVIDER_CALL_TIMEOUT,
            max_staging_bytes: self.staging_bytes,
        }
    }
}
