use super::{invalid, types::*};
use crate::host_support::Result;
use weft_core::items::{ItemFile, ItemPeerVersion, ItemSpaceKey, ItemVersion};

#[allow(clippy::all)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/writeback_modules.rs"));
}
pub use generated::trove::writeback::v1 as api;

fn peer(value: &PeerInstance) -> api::PeerInstance {
    api::PeerInstance {
        node_id: value.node_id.clone(),
        service_generation: value.service_generation.clone(),
        ..Default::default()
    }
}
fn native_peer(value: &api::PeerInstance) -> PeerInstance {
    PeerInstance {
        node_id: value.node_id.clone(),
        service_generation: value.service_generation.clone(),
    }
}
fn version(value: &ItemVersion) -> Vec<api::PeerVersion> {
    value
        .iter()
        .map(|v| api::PeerVersion {
            peer_id: v.peer_id,
            counter: v.counter,
            ..Default::default()
        })
        .collect()
}
fn native_version(value: &[api::PeerVersion]) -> ItemVersion {
    value
        .iter()
        .map(|v| ItemPeerVersion {
            peer_id: v.peer_id,
            counter: v.counter,
        })
        .collect()
}

pub fn request(value: &Request) -> api::ReceivePublishedRequest {
    api::ReceivePublishedRequest {
        source: Some(peer(&value.source)).into(),
        target: Some(peer(&value.target)).into(),
        space: Some(api::Space {
            app_id: value.space.app_id.clone(),
            workspace_id: value.space.workspace_id.clone(),
            ..Default::default()
        })
        .into(),
        mount_id: value.mount_id.clone(),
        session_id: value.session_id.clone(),
        receipt: Some(api::FileReceipt {
            operation_id: value.receipt.operation_id.clone(),
            canonical_item_id: value.receipt.canonical_item_id.clone(),
            file: Some(api::FileVersion {
                hash: value.receipt.file.hash.clone(),
                size: value.receipt.file.size,
                media_type: value.receipt.file.media_type.clone(),
                ..Default::default()
            })
            .into(),
            catalog_revision: value.receipt.catalog_revision,
            ..Default::default()
        })
        .into(),
        source_epoch: value.source_epoch.clone(),
        required_applied: version(&value.required_applied),
        ..Default::default()
    }
}

pub fn native_request(value: api::ReceivePublishedRequest) -> Result<Request> {
    let scope = value.space.as_option().ok_or_else(invalid)?;
    let receipt = value.receipt.as_option().ok_or_else(invalid)?;
    let file = receipt.file.as_option().ok_or_else(invalid)?;
    let value = Request {
        source: native_peer(value.source.as_option().ok_or_else(invalid)?),
        target: native_peer(value.target.as_option().ok_or_else(invalid)?),
        space: ItemSpaceKey {
            app_id: scope.app_id.clone(),
            workspace_id: scope.workspace_id.clone(),
        },
        mount_id: value.mount_id,
        session_id: value.session_id,
        receipt: Receipt {
            operation_id: receipt.operation_id.clone(),
            canonical_item_id: receipt.canonical_item_id.clone(),
            file: ItemFile {
                hash: file.hash.clone(),
                size: file.size,
                media_type: file.media_type.clone(),
            },
            catalog_revision: receipt.catalog_revision,
        },
        source_epoch: value.source_epoch,
        required_applied: native_version(&value.required_applied),
    };
    value.validate()?;
    Ok(value)
}

pub fn reply(value: Reply) -> api::ReceivePublishedReply {
    use api::receive_published_reply::Result as Value;
    let result = match value {
        Reply::Pending(Stage::WaitingMetadata) => Value::WaitingMetadata(Box::default()),
        Reply::Pending(Stage::Receiving) => Value::Receiving(Box::default()),
        Reply::Pending(Stage::Verifying) => Value::Verifying(Box::default()),
        Reply::Ready(value) => Value::Ready(Box::new(api::ReceivedPublished {
            request: Some(request(&value.request)).into(),
            nas_applied: version(&value.nas_applied),
            verified_hash: value.verified_hash,
            verified_size: value.verified_size,
            verified_bytes: value.verified_bytes,
            ..Default::default()
        })),
    };
    api::ReceivePublishedReply {
        result: Some(result),
        ..Default::default()
    }
}

pub fn native_reply(value: api::ReceivePublishedReply) -> Result<Reply> {
    use api::receive_published_reply::Result as Value;
    Ok(match value.result.ok_or_else(invalid)? {
        Value::WaitingMetadata(_) => Reply::Pending(Stage::WaitingMetadata),
        Value::Receiving(_) => Reply::Pending(Stage::Receiving),
        Value::Verifying(_) => Reply::Pending(Stage::Verifying),
        Value::Ready(value) => Reply::Ready(Box::new(Ready {
            request: native_request(value.request.as_option().ok_or_else(invalid)?.clone())?,
            nas_applied: native_version(&value.nas_applied),
            verified_hash: value.verified_hash,
            verified_size: value.verified_size,
            verified_bytes: value.verified_bytes,
        })),
    })
}
