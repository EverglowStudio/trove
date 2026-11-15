use crate::host_support::{Error, Result, peer, private_file};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use weft_core::peer::PeerScope;
use weft_file_cache::ReadPeer;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mapping {
    local_workspace_id: String,
    remote_workspace_id: String,
    expected_node_id: String,
    pair_file: PathBuf,
}

pub(super) fn read(path: &Path, local_workspace_id: &str) -> Result<ReadPeer> {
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
    let scope = PeerScope {
        app_id: "trove".into(),
        workspace_id: mapping.remote_workspace_id,
    };
    scope
        .validate()
        .map_err(|_| Error::Invalid("invalid remote peer scope"))?;
    if mapping.expected_node_id.is_empty() || mapping.expected_node_id.len() > 128 {
        return Err(Error::Invalid("expected NAS node identity is required"));
    }
    let record = peer::read(&mapping.pair_file, &scope.workspace_id)?;
    // No item_pair call will validate or persist this record.
    record
        .validate()
        .map_err(|_| Error::Invalid("invalid HTTPS peer identity, origin or credentials"))?;
    let client = peer::client(&record)?;
    ReadPeer::scoped(client, scope, mapping.expected_node_id)
        .map_err(|_| Error::Invalid("invalid scoped read peer"))
}
