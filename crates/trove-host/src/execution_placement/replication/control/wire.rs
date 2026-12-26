use super::{Accepted, ControlFailure, Finished, MAX_CONTROL_BYTES, api as pb, failure};
use buffa::Message;
use connectrpc::ConnectError;
use trove_management::{
    api as common,
    placement::{FixedArtifact, PlacementKey, PublishedFile, retention::*},
};
use weft_ingest::jobs::{IncrementalDiscovery, JobKey, SourceTarget, SubmitJob};
use weft_storage::items::{
    ItemFile, ItemPeerVersion, ItemSpaceKey, ItemVersion, MAX_SPACE_PEERS, valid_space_version,
};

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
        public_metadata: v.public_metadata,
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
        incremental: v.incremental_discovery.map(incremental).transpose()?,
        name: v.name,
        max_file_bytes: v.max_file_bytes,
    };
    value.validate().map_err(|_| missing())?;
    Ok(value)
}
fn incremental(bytes: Vec<u8>) -> Result<IncrementalDiscovery, ConnectError> {
    use weft_plugin_sdk::{IncrementalDiscovery as Wire, incremental_discovery::Start};
    let wire = Wire::decode_from_slice(&bytes).map_err(|_| missing())?;
    checked(&wire)?;
    Ok(match wire.start {
        None => IncrementalDiscovery::Initial,
        Some(Start::Checkpoint(value)) => IncrementalDiscovery::Checkpoint(value),
        Some(Start::Backfill(range)) => {
            checked(&*range)?;
            IncrementalDiscovery::Backfill {
                after: range.after,
                through: range.through,
            }
        }
    })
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
    // Bound allocation before converting both writer classes to storage types.
    if v.is_empty() || v.len() > 2 * MAX_SPACE_PEERS {
        return Err(missing());
    }
    let mut version = Vec::with_capacity(v.len());
    for entry in v {
        checked(&entry)?;
        version.push(ItemPeerVersion {
            peer_id: entry.peer_id,
            counter: entry.counter,
        });
    }
    if !valid_space_version(&version) {
        return Err(missing());
    }
    Ok(version)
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

#[cfg(test)]
mod subscription_inputs {
    use super::*;

    #[test]
    fn space_version_wire_requires_a_nonempty_canonical_prefix() {
        let mixed: ItemVersion = (1..=1024)
            .chain([1 << 63])
            .map(|peer_id| ItemPeerVersion {
                peer_id,
                counter: 1,
            })
            .collect();
        assert_eq!(version(version_wire(mixed.clone())).unwrap(), mixed);
        assert!(version(vec![]).is_err());
        for peer_id in [1, 1_u64 << 63] {
            let excess = (peer_id..=peer_id + 1024)
                .map(|peer_id| ItemPeerVersion {
                    peer_id,
                    counter: 1,
                })
                .collect();
            assert!(version(version_wire(excess)).is_err());
        }
        assert!(
            version(version_wire(vec![ItemPeerVersion {
                peer_id: 1 << 63,
                counter: 2
            }]))
            .is_err()
        );
    }

    #[test]
    fn retention_roundtrips_the_original_publication_intent() {
        let ordinary = SubmitJob {
            key: JobKey {
                namespace: "test".into(),
                command_id: "command".into(),
            },
            publication_scope: "stable".into(),
            target_node: "node".into(),
            plugin_id: "fixture".into(),
            artifact: "build".into(),
            space: ItemSpaceKey {
                app_id: "test".into(),
                workspace_id: "space".into(),
            },
            parent_item_id: None,
            source: "root".into(),
            expected_root: Some(SourceTarget {
                id: "root".into(),
                name: "Root".into(),
                version: "v1".into(),
                size: None,
                directory: true,
                public_metadata: b"public".to_vec(),
            }),
            name: "Root".into(),
            max_file_bytes: 1024,
            incremental: None,
        };
        for bounds in [
            None,
            Some(IncrementalDiscovery::Initial),
            Some(IncrementalDiscovery::Checkpoint(vec![3])),
            Some(IncrementalDiscovery::Backfill {
                after: vec![3],
                through: vec![7],
            }),
        ] {
            let submitted = SubmitJob {
                incremental: bounds,
                ..ordinary.clone()
            };
            assert_eq!(publication(submitted.clone().into()).unwrap(), submitted);
        }
    }
}
