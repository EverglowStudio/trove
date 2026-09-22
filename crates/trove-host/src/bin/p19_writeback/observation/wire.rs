use super::api;
use crate::{
    p19_support::Result,
    p19_writeback::{CONTROL_BYTES, integrity, types::*},
};
use buffa::Message;
use std::io::{self, Write};
use weft_core::items::{ItemSpaceKey, ItemVersion};

pub(super) fn peer(value: &PeerInstance) -> api::PeerInstance {
    api::PeerInstance {
        node_id: value.node_id.clone(),
        service_generation: value.service_generation.clone(),
        ..Default::default()
    }
}

pub(super) fn space(value: &ItemSpaceKey) -> api::Space {
    api::Space {
        app_id: value.app_id.clone(),
        workspace_id: value.workspace_id.clone(),
        ..Default::default()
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

pub(super) fn received(value: &Ready) -> api::ReceivedPublished {
    api::ReceivedPublished {
        request: Some(crate::p19_writeback::wire::request(&value.request)).into(),
        nas_applied: version(&value.nas_applied),
        verified_hash: value.verified_hash.clone(),
        verified_size: value.verified_size,
        verified_bytes: value.verified_bytes,
        ..Default::default()
    }
}

pub(super) fn current(
    page: weft_file_host::mount::WritebackPage,
    source: &PeerInstance,
    expected_space: &ItemSpaceKey,
    mount_id: &str,
) -> Result<api::CurrentPage> {
    if page.source_node_id != source.node_id
        || page.space != *expected_space
        || page.mount_id != mount_id
    {
        return Err(integrity());
    }
    let mut entries = Vec::with_capacity(page.entries.len());
    for snapshot in page.entries {
        if snapshot.request.space != *expected_space {
            return Err(integrity());
        }
        let published = snapshot
            .published_receipt()
            .map_err(weft_file_host::Error::from)?;
        let published = match published {
            Some(receipt) => Some(api::PublishedState {
                receipt: Some(api::FileReceipt {
                    operation_id: receipt.operation_id,
                    canonical_item_id: receipt.canonical_item_id,
                    file: Some(api::FileVersion {
                        hash: receipt.file.hash,
                        size: receipt.file.size,
                        media_type: receipt.file.media_type,
                        ..Default::default()
                    })
                    .into(),
                    catalog_revision: receipt.catalog_revision,
                    ..Default::default()
                })
                .into(),
                remote_acknowledged: snapshot
                    .pending
                    .as_ref()
                    .ok_or_else(integrity)?
                    .remote_acknowledged,
                ..Default::default()
            }),
            None => None,
        };
        use weft_writeback::Phase;
        let phase = match snapshot.phase {
            Phase::Initializing => api::WritebackPhase::Initializing,
            Phase::Dirty => api::WritebackPhase::Dirty,
            Phase::Applying => api::WritebackPhase::Applying,
            Phase::Sealing => api::WritebackPhase::Sealing,
            Phase::PendingPublish => api::WritebackPhase::PendingPublish,
            Phase::Published => api::WritebackPhase::Published,
            Phase::Retiring => api::WritebackPhase::Retiring,
        };
        entries.push(api::CurrentSession {
            session_id: snapshot.request.session_id,
            phase: phase.into(),
            published: published.into(),
            ..Default::default()
        });
    }
    Ok(api::CurrentPage {
        source: Some(peer(source)).into(),
        mount_id: page.mount_id,
        space: Some(space(&page.space)).into(),
        source_node_id: page.source_node_id,
        source_epoch: page.source_epoch,
        required_applied: version(&page.required_applied),
        through: page.through,
        exhausted: page.exhausted,
        entries,
        ..Default::default()
    })
}

/// Count both supported wire formats without allocating a second encoded body.
/// All production messages use the generated, fallible buffa size implementation.
pub(super) fn frame_size<T: Message + serde::Serialize>(value: &T) -> Option<usize> {
    let protobuf = value.try_encoded_len().ok()? as usize;
    if protobuf > CONTROL_BYTES {
        return None;
    }
    let mut json = Count(0);
    serde_json::to_writer(&mut json, value).ok()?;
    Some(protobuf.max(json.0))
}

pub(super) fn require_frame<T: Message + serde::Serialize>(value: &T) -> Result<()> {
    frame_size(value).map(|_| ()).ok_or_else(|| {
        weft_core::ConnectError::resource_exhausted("writeback observation frame exceeds limit")
            .into()
    })
}

struct Count(usize);
impl Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let next = self
            .0
            .checked_add(bytes.len())
            .filter(|next| *next <= CONTROL_BYTES)
            .ok_or_else(|| io::Error::other("observation frame limit"))?;
        self.0 = next;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Codec limits only, not business evidence or a synthetic ACK fixture.
    #[test]
    fn both_proto_and_json_frames_are_bounded_without_truncation() {
        let request = api::ReadCurrentRequest {
            after: "x".repeat(CONTROL_BYTES),
            ..Default::default()
        };
        assert!(frame_size(&request).is_none());
        let request = api::ReadCurrentRequest {
            after: "\n".repeat(CONTROL_BYTES / 2),
            ..Default::default()
        };
        assert!((request.try_encoded_len().unwrap() as usize) < CONTROL_BYTES);
        assert!(frame_size(&request).is_none());
    }
}
