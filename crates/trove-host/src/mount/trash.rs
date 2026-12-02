//! A mount sends managed file mutations to the library which owns its members.
use crate::{Error, Result};
use std::{sync::Arc, time::Duration};
use trove_management::{
    Management,
    api::{ManagementServiceClient, TrashMemberRequest},
    recently_deleted::TrashScope,
    remote::RemoteAuthorization,
};
use weft_core::{ErrorCode, client::Client, peer::PeerScope, transport::Transport};
use weft_file_cache::ReadPeer;
use weft_mount_catalog::{CatalogError, CatalogResult};

#[derive(Clone)]
pub struct RemoteVolume {
    pub(super) bytes: ReadPeer,
    authority: Option<Arc<RemoteAuthority>>,
}

impl RemoteVolume {
    pub fn read_peer(&self) -> &ReadPeer {
        &self.bytes
    }

    pub fn read_only(bytes: ReadPeer) -> Self {
        Self {
            bytes,
            authority: None,
        }
    }

    /// Both planes use the same HTTPS connection. Only Management gets the additional capability.
    pub fn managed(client: Client, scope: PeerScope, node: String, token: &str) -> Result<Self> {
        if scope.app_id != "trove" {
            return Err(Error::Invalid("expected a Trove Library peer"));
        }
        let bytes = ReadPeer::scoped(client.clone(), scope.clone(), node.clone())
            .map_err(|_| Error::Invalid("invalid managed mount peer"))?;
        let management = RemoteAuthorization::new(token)
            .and_then(|auth| auth.connect(&client))
            .map_err(Error::Invalid)?;
        Ok(Self {
            bytes,
            authority: Some(Arc::new(RemoteAuthority {
                client,
                scope,
                node,
                management,
            })),
        })
    }

    pub async fn close(&self) {
        self.bytes.close().await;
    }

    pub(super) fn authority(&self) -> Option<Authority> {
        self.authority.clone().map(Authority::Remote)
    }
}

pub(super) struct RemoteAuthority {
    client: Client,
    scope: PeerScope,
    node: String,
    management: ManagementServiceClient<Transport>,
}

impl RemoteAuthority {
    async fn verify(&self, workspace: &str) -> CatalogResult<()> {
        if workspace != self.scope.workspace_id {
            return Err(CatalogError::PermissionDenied);
        }
        let identity = self
            .client
            .peer_identity(self.scope.clone())
            .await
            .map_err(|error| authority_error(error.code))?;
        if identity.app_id != self.scope.app_id
            || identity.workspace_id != workspace
            || identity.node_id != self.node
            || identity.service_generation.is_empty()
        {
            return Err(CatalogError::PermissionDenied);
        }
        Ok(())
    }
}

pub(super) enum Authority {
    Local(Arc<Management>),
    Remote(Arc<RemoteAuthority>),
}

impl Authority {
    pub(super) async fn delete(&self, request: TrashMemberRequest) -> CatalogResult<()> {
        let workspace = &request.workspace_id;
        match self {
            Self::Local(host) => {
                let scope = TrashScope::library_owner(workspace)
                    .map_err(|error| authority_error(error.code()))?;
                host.delete_member(&scope, request)
                    .await
                    .map_err(|error| authority_error(error.code()))?;
            }
            Self::Remote(remote) => {
                tokio::time::timeout(Duration::from_secs(15), async {
                    remote.verify(&request.workspace_id).await?;
                    remote
                        .management
                        .delete_member(request)
                        .await
                        .map_err(|error| authority_error(error.code))?;
                    Ok::<(), CatalogError>(())
                })
                .await
                .map_err(|_| CatalogError::AuthorityUnavailable)??;
            }
        }
        Ok(())
    }
}

fn authority_error(code: ErrorCode) -> CatalogError {
    match code {
        ErrorCode::Unauthenticated | ErrorCode::PermissionDenied => CatalogError::PermissionDenied,
        ErrorCode::Unavailable | ErrorCode::DeadlineExceeded | ErrorCode::Canceled => {
            CatalogError::AuthorityUnavailable
        }
        ErrorCode::NotFound => CatalogError::NotFound,
        ErrorCode::InvalidArgument => CatalogError::Invalid,
        ErrorCode::ResourceExhausted => CatalogError::Capacity,
        ErrorCode::Aborted | ErrorCode::AlreadyExists | ErrorCode::FailedPrecondition => {
            CatalogError::Conflict
        }
        _ => CatalogError::AuthorityUnavailable,
    }
}
