//! Dedicated endpoint for account pulls and delegated inventory reads.
use crate::host_support::{Error, Result, private_file};
use serde::Deserialize;
use std::{collections::BTreeSet, io, net::SocketAddr, path::PathBuf, sync::Arc};
use subtle::ConstantTimeEq;
use trove_management::{ManagementStore, account_inventory::reader::ReaderRpc};
use uuid::Uuid;
use weft_account_private::{CAPABILITY_HEADER, PrivateService};
use weft_core::{
    CancellationToken, ConnectError,
    lan::{LanConfig, serve_lan_service},
    peer::{PeerScope, PeerService},
    rpc::configured_service,
    service::Owner,
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    listen: SocketAddr,
    token_file: PathBuf,
    grant_ids: BTreeSet<Uuid>,
}

impl Config {
    #[allow(dead_code)]
    pub fn listen(&self) -> SocketAddr {
        self.listen
    }

    pub fn validate(&self) -> Result<()> {
        if !self.token_file.is_absolute() || self.grant_ids.iter().any(Uuid::is_nil) {
            return Err(Error::Invalid("invalid account pull issuer configuration"));
        }
        Ok(())
    }

    pub fn load(
        &self,
        cert: &[u8],
        key: &[u8],
        library: &str,
        management: Option<&str>,
        worker: Option<&str>,
    ) -> Result<Endpoint> {
        let token = private_file::text(&self.token_file, 514, true)?;
        let tls = LanConfig::from_pem(cert, key, &token)?;
        // All four token loads have already passed the platform bearer grammar.
        let secret = token.trim_end_matches(['\r', '\n']).as_bytes();
        for other in [Some(library), management, worker].into_iter().flatten() {
            if bool::from(secret.ct_eq(other.trim_end_matches(['\r', '\n']).as_bytes())) {
                return Err(Error::Invalid(
                    "account pull issuer requires a distinct token",
                ));
            }
        }
        let normalized_token: Arc<str> = token
            .strip_suffix("\r\n")
            .or_else(|| token.strip_suffix('\n'))
            .unwrap_or(&token)
            .into();
        Ok(Endpoint {
            listen: self.listen,
            tls,
            token: normalized_token,
            grant_ids: self.grant_ids.clone(),
        })
    }
}

pub struct Endpoint {
    listen: SocketAddr,
    tls: LanConfig,
    token: Arc<str>,
    grant_ids: BTreeSet<Uuid>,
}

impl Endpoint {
    pub fn build_router(
        &self,
        owner: Arc<Owner>,
        management: ManagementStore,
        workspace: &str,
    ) -> Result<connectrpc::Router> {
        let peer = PeerService::new(
            owner.clone(),
            PeerScope {
                app_id: "trove".into(),
                workspace_id: workspace.into(),
            },
        )
        .map_err(|_| Error::Invalid("invalid NAS peer scope"))?;
        let router = peer.register(connectrpc::Router::new());
        let grant_ids = self.grant_ids.clone();
        let authorize = Arc::new(move |ctx: &connectrpc::RequestContext| {
            let denied = || ConnectError::permission_denied("account pull issuer access denied");
            if !matches!(
                ctx.path(),
                Some(
                    "/weft.account_private.v1.AccountPrivateService/PrivatePage"
                        | "/weft.account_private.v1.AccountPrivateService/PrivateAck"
                )
            ) {
                return Err(denied());
            }
            // PrivateService checks the full capability and authorizes this exact
            // request against the live grant in the Page or Ack transaction.
            let grant = ctx
                .header(CAPABILITY_HEADER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.split_once(':'))
                .and_then(|(id, _)| Uuid::parse_str(id).ok());
            if !grant.is_some_and(|id| grant_ids.contains(&id)) {
                return Err(denied());
            }
            Ok(())
        });
        let router = PrivateService::register(owner, authorize, router);
        Ok(ReaderRpc::register(management, router))
    }

    pub fn token(&self) -> Arc<str> {
        self.token.clone()
    }

    pub async fn bind(
        self,
        owner: Arc<Owner>,
        management: ManagementStore,
        workspace: &str,
        stop: CancellationToken,
    ) -> Result<impl Future<Output = io::Result<()>> + use<>> {
        let router = self.build_router(owner, management, workspace)?;
        let socket = tokio::net::TcpListener::bind(self.listen)
            .await
            .map_err(|e| Error::io("bind account pull issuer TLS listener", e))?;
        Ok(serve_lan_service(
            socket,
            configured_service(router),
            stop,
            self.tls,
        ))
    }
}
