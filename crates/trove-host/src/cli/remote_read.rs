use crate::host_support::{Error, Result, peer, private_file};
use serde::Deserialize;
use std::path::{Path, PathBuf};
#[cfg(target_os = "macos")]
use std::sync::Arc;
#[cfg(target_os = "macos")]
use trove_host::mount::RemoteVolume;
#[cfg(target_os = "macos")]
use weft_core::peer::RouteError;
use weft_core::peer::{PeerScope, RouteConfig};
#[cfg(target_os = "macos")]
#[path = "metadata_sync.rs"]
mod metadata_sync;
#[cfg(target_os = "macos")]
use weft_core::service::Owner;
#[cfg(target_os = "macos")]
use weft_file_cache::ReadPeer;
use weft_storage::pairings::PairingRecord;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mapping {
    local_workspace_id: String,
    remote_workspace_id: String,
    expected_node_id: String,
    pair_file: PathBuf,
    management_token_file: Option<PathBuf>,
}

/// Verified candidate metadata peer for standalone `sync-init`.
pub(super) struct SyncPeer {
    pub(super) route: RouteConfig,
    pub(super) record: PairingRecord,
    pub(super) protected_files: Vec<PathBuf>,
}

#[cfg(target_os = "macos")]
pub(super) struct MountPeer {
    pub(super) volume: RemoteVolume,
    metadata: Option<(RouteConfig, PairingRecord)>,
    pub(super) protected_files: Vec<PathBuf>,
}

#[cfg(target_os = "macos")]
impl MountPeer {
    pub(super) fn metadata_route(&self) -> Option<RouteConfig> {
        self.metadata.as_ref().map(|(route, _)| route.clone())
    }

    pub(super) async fn start_metadata(
        &mut self,
        owner: &Arc<Owner>,
    ) -> std::result::Result<Option<metadata_sync::MetadataSession>, RouteError> {
        match self.metadata.take() {
            Some((route, peer)) => metadata_sync::MetadataSession::open(owner, route, peer)
                .await
                .map(Some),
            None => Ok(None),
        }
    }
}

fn read_mapping_and_record(
    path: &Path,
    local_workspace_id: &str,
    sync_metadata: bool,
) -> Result<(Mapping, PeerScope, PairingRecord, Vec<PathBuf>)> {
    let mapping: Mapping = private_file::json(path)?;
    // Item workspace keys and PeerScope components have different grammars.
    // Compare the actual Item key before looking up any other file.
    if mapping.local_workspace_id != local_workspace_id
        || local_workspace_id.is_empty()
        || local_workspace_id.len() > 128
        || local_workspace_id.contains('\0')
    {
        return Err(Error::Invalid(
            "remote read mapping does not match the local Item workspace",
        ));
    }
    if sync_metadata && mapping.remote_workspace_id != local_workspace_id {
        return Err(Error::Invalid(
            "metadata synchronization requires the mount and NAS to use the same Item workspace",
        ));
    }
    if mapping.management_token_file.is_some() && !sync_metadata {
        return Err(Error::Invalid(
            "managed file operations require synchronized metadata",
        ));
    }
    let scope = PeerScope {
        app_id: "trove".into(),
        workspace_id: mapping.remote_workspace_id.clone(),
    };
    scope
        .validate()
        .map_err(|_| Error::Invalid("invalid remote peer scope"))?;
    if mapping.expected_node_id.is_empty() || mapping.expected_node_id.len() > 128 {
        return Err(Error::Invalid("expected NAS node identity is required"));
    }
    let (record, mut protected_files) =
        peer::read_with_paths(&mapping.pair_file, &scope.workspace_id)?;
    record
        .validate()
        .map_err(|_| Error::Invalid("invalid HTTPS peer identity, origin or credentials"))?;
    protected_files.push(mapping.pair_file.clone());
    if let Some(token_path) = &mapping.management_token_file {
        protected_files.push(token_path.clone());
    }
    Ok((mapping, scope, record, protected_files))
}

/// Read and strictly validate the candidate peer mapping for standalone initial sync.
/// Always enforces synchronized workspace equality and TLS/token validation without opening a mount volume.
pub(super) fn read_sync_peer(
    path: &Path,
    local_workspace_id: &str,
) -> Result<(SyncPeer, weft_core::client::Client)> {
    let (mapping, scope, record, protected_files) =
        read_mapping_and_record(path, local_workspace_id, true)?;
    // Validate TLS certificate and bearer token before touching the local library or network.
    let probe = peer::client(&record)?;
    let route = RouteConfig {
        scope,
        target_node_id: mapping.expected_node_id,
        lan_pairing_id: record.id.clone(),
        cloud: None,
        cached_lan_origins: Vec::new(),
    };
    route
        .validate()
        .map_err(|_| Error::Invalid("invalid metadata peer route"))?;
    Ok((
        SyncPeer {
            route,
            record,
            protected_files,
        },
        probe,
    ))
}

#[cfg(target_os = "macos")]
pub(super) fn read(
    path: &Path,
    local_workspace_id: &str,
    sync_metadata: bool,
) -> Result<MountPeer> {
    let (mapping, scope, record, protected_files) =
        read_mapping_and_record(path, local_workspace_id, sync_metadata)?;
    let client = peer::client(&record)?;
    let volume = match &mapping.management_token_file {
        Some(path) => {
            let token = private_file::text(path, 514, true)?;
            RemoteVolume::managed(
                client,
                scope.clone(),
                mapping.expected_node_id.clone(),
                &token,
            )?
        }
        None => RemoteVolume::read_only(
            ReadPeer::scoped(client, scope.clone(), mapping.expected_node_id.clone())
                .map_err(|_| Error::Invalid("invalid scoped read peer"))?,
        ),
    };
    let metadata = sync_metadata.then(|| {
        (
            RouteConfig {
                scope,
                target_node_id: mapping.expected_node_id,
                lan_pairing_id: record.id.clone(),
                cloud: None,
                cached_lan_origins: Vec::new(),
            },
            record,
        )
    });
    if let Some((route, _)) = &metadata {
        route
            .validate()
            .map_err(|_| Error::Invalid("invalid metadata peer route"))?;
    }
    Ok(MountPeer {
        volume,
        metadata,
        protected_files,
    })
}
