use super::{Accepted, ControlFailure, Finished, MAX_CONTROL_BYTES, api as pb, failure};
use buffa::Message;
use connectrpc::ConnectError;
use trove_management::{
    api as common,
    placement::{FixedArtifact, PlacementKey, PublishedFile, retention::*},
};
use weft_ingest::jobs::{JobKey, SourceTarget, SubmitJob};
use weft_storage::items::{ItemFile, ItemPeerVersion, ItemSpaceKey, ItemVersion};

mod artifact;
mod events;
mod records;

pub(super) fn checked<M: Message + buffa::ExtensionSet>(v: &M) -> Result<(), ConnectError> {
    if !v.unknown_fields().is_empty() {
        return Err(ConnectError::invalid_argument("unknown retention fields"));
    }
    if v.compute_size(&mut Default::default()) as usize > MAX_CONTROL_BYTES {
        return Err(ConnectError::resource_exhausted("retention control budget"));
    }
    Ok(())
}
pub(super) fn missing() -> ConnectError {
    ConnectError::invalid_argument("missing retention field")
}
pub(super) fn space(v: common::PublicationItemSpace) -> Result<ItemSpaceKey, ConnectError> {
    checked(&v)?;
    Ok(ItemSpaceKey {
        app_id: v.app_id,
        workspace_id: v.workspace_id,
    })
}
fn job(v: common::PublicationJobKey) -> Result<JobKey, ConnectError> {
    checked(&v)?;
    let value = JobKey {
        namespace: v.namespace,
        command_id: v.command_id,
    };
    value.validate().map_err(|_| missing())?;
    Ok(value)
}
pub(crate) fn source(v: common::PublicationSourceTarget) -> Result<SourceTarget, ConnectError> {
    checked(&v)?;
    let value = SourceTarget {
        id: v.id,
        name: v.name,
        version: v.version,
        size: v.size,
        directory: v.directory,
    };
    value.validate().map_err(|_| missing())?;
    Ok(value)
}
pub(crate) fn publication(v: common::PublicationSubmitJob) -> Result<SubmitJob, ConnectError> {
    checked(&v)?;
    let value = SubmitJob {
        key: job(v.key.into_option().ok_or_else(missing)?)?,
        publication_scope: v.publication_scope,
        target_node: v.target_node,
        plugin_id: v.plugin_id,
        artifact: v.artifact,
        space: space(v.space.into_option().ok_or_else(missing)?)?,
        parent_item_id: v.parent_item_id,
        source: v.source,
        expected_root: v.expected_root.into_option().map(source).transpose()?,
        name: v.name,
        max_file_bytes: v.max_file_bytes,
    };
    value.validate().map_err(|_| missing())?;
    Ok(value)
}
fn file(v: common::PublicationFile) -> Result<ItemFile, ConnectError> {
    checked(&v)?;
    Ok(ItemFile {
        hash: v.hash,
        size: v.size,
        media_type: v.media_type,
    })
}
fn version(v: Vec<pb::ItemPeerVersion>) -> Result<ItemVersion, ConnectError> {
    if v.is_empty()
        || v.len() > weft_storage::items::MAX_SPACE_PEERS
        || v.windows(2).any(|p| p[0].peer_id >= p[1].peer_id)
    {
        return Err(missing());
    }
    v.into_iter()
        .map(|v| {
            checked(&v)?;
            if v.counter == 0 || v.counter > i32::MAX as u32 {
                return Err(missing());
            }
            Ok(ItemPeerVersion {
                peer_id: v.peer_id,
                counter: v.counter,
            })
        })
        .collect()
}
fn version_wire(v: ItemVersion) -> Vec<pb::ItemPeerVersion> {
    v.into_iter()
        .map(|v| pb::ItemPeerVersion {
            peer_id: v.peer_id,
            counter: v.counter,
            ..Default::default()
        })
        .collect()
}
