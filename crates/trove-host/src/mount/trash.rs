//! A mount sends managed file mutations to the library which owns its members.
use crate::{Error, Result};
use std::{sync::Arc, time::Duration};
use trove_management::{
    Management,
    api::{
        ManagementServiceClient, MemberTrashReceipt, RecentlyDeletedEntries, RecentlyDeletedEntry,
        RecentlyDeletedKey, RecentlyDeletedPage, TrashMemberRequest,
    },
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
    pub fn manages_files(&self) -> bool {
        self.authority.is_some()
    }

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
    pub(super) fn node_id(&self) -> &str {
        &self.node
    }

    pub(super) async fn reclamation_page(
        &self,
        workspace: &str,
        after: String,
    ) -> CatalogResult<trove_management::recently_deleted::reclamation::replica::Page> {
        use trove_management::api::ReplicaReclamationRequest;
        let reply = self
            .call(
                workspace,
                self.management
                    .replica_reclamation(ReplicaReclamationRequest {
                        workspace_id: workspace.into(),
                        after,
                        ..Default::default()
                    }),
            )
            .await?
            .into_owned();
        if reply.json.len() > trove_management::rpc::MAX_CONTROL_BYTES / 2 {
            return Err(CatalogError::Capacity);
        }
        serde_json::from_slice(&reply.json).map_err(|_| CatalogError::Schema)
    }

    async fn call<T>(
        &self,
        workspace: &str,
        operation: impl Future<Output = std::result::Result<T, weft_core::ConnectError>>,
    ) -> CatalogResult<T> {
        tokio::time::timeout(Duration::from_secs(15), async {
            self.verify(workspace).await?;
            operation.await.map_err(|error| authority_error(error.code))
        })
        .await
        .map_err(|_| CatalogError::AuthorityUnavailable)?
    }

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
    pub(super) async fn list(
        &self,
        request: RecentlyDeletedPage,
    ) -> CatalogResult<RecentlyDeletedEntries> {
        let workspace = request.workspace_id.clone();
        match self {
            Self::Local(host) => host
                .list_recently_deleted(&local_scope(&workspace)?, request)
                .await
                .map_err(|e| authority_error(e.code())),
            Self::Remote(remote) => {
                remote
                    .call(&workspace, async {
                        Ok(remote
                            .management
                            .list_recently_deleted(request)
                            .await?
                            .into_owned())
                    })
                    .await
            }
        }
    }

    pub(super) async fn get(&self, key: RecentlyDeletedKey) -> CatalogResult<RecentlyDeletedEntry> {
        let workspace = key.workspace_id.clone();
        match self {
            Self::Local(host) => host
                .get_recently_deleted(&local_scope(&workspace)?, key)
                .await
                .map_err(|e| authority_error(e.code())),
            Self::Remote(remote) => {
                remote
                    .call(&workspace, async {
                        Ok(remote
                            .management
                            .get_recently_deleted(key)
                            .await?
                            .into_owned())
                    })
                    .await
            }
        }
    }

    pub(super) async fn delete(
        &self,
        request: TrashMemberRequest,
    ) -> CatalogResult<MemberTrashReceipt> {
        let workspace = request.workspace_id.clone();
        match self {
            Self::Local(host) => {
                let scope = local_scope(&workspace)?;
                host.delete_member(&scope, request)
                    .await
                    .map_err(|error| authority_error(error.code()))
            }
            Self::Remote(remote) => {
                remote
                    .call(&workspace, async {
                        Ok(remote.management.delete_member(request).await?.into_owned())
                    })
                    .await
            }
        }
    }
}

fn local_scope(workspace: &str) -> CatalogResult<TrashScope> {
    TrashScope::library_owner(workspace).map_err(|e| authority_error(e.code()))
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
