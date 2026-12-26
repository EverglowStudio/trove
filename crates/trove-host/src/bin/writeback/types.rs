use super::{integrity, invalid};
use crate::host_support::Result;
use weft_core::items::{ItemFile, ItemSpaceKey, ItemVersion, MAX_ITEM_FILE_BYTES, MAX_SPACE_PEERS};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerInstance {
    pub node_id: String,
    pub service_generation: String,
}

/// Lossless transport projection of writeback's FileReceipt. No publication rules.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub operation_id: String,
    pub canonical_item_id: String,
    pub file: ItemFile,
    pub catalog_revision: u64,
}

#[cfg(target_os = "macos")]
impl From<&weft_writeback::FileReceipt> for Receipt {
    fn from(receipt: &weft_writeback::FileReceipt) -> Self {
        Self {
            operation_id: receipt.operation_id.clone(),
            canonical_item_id: receipt.canonical_item_id.clone(),
            file: receipt.file.clone(),
            catalog_revision: receipt.catalog_revision,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub source: PeerInstance,
    pub target: PeerInstance,
    pub space: ItemSpaceKey,
    pub mount_id: String,
    pub session_id: String,
    pub receipt: Receipt,
    pub source_epoch: String,
    pub required_applied: ItemVersion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    WaitingMetadata,
    Receiving,
    Verifying,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ready {
    pub request: Request,
    pub nas_applied: ItemVersion,
    pub verified_hash: String,
    pub verified_size: u64,
    pub verified_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Pending(Stage),
    Ready(Box<Ready>),
}

pub fn component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

pub fn uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

pub fn version(value: &ItemVersion) -> Result<()> {
    if value.len() > MAX_SPACE_PEERS
        || value
            .iter()
            .any(|v| v.counter == 0 || v.counter > i32::MAX as u32)
        || value.windows(2).any(|v| v[0].peer_id >= v[1].peer_id)
    {
        return Err(invalid());
    }
    Ok(())
}

#[test]
fn space_version_writeback_allows_empty_and_mixed_prefixes() {
    use weft_storage::items::ItemPeerVersion;
    version(&vec![]).unwrap();
    let mut applied: ItemVersion = (1..=1024)
        .map(|peer_id| ItemPeerVersion {
            peer_id,
            counter: 1,
        })
        .collect();
    applied.push(ItemPeerVersion {
        peer_id: 1 << 63,
        counter: 1,
    });
    version(&applied).unwrap();
    assert!(
        version(&vec![ItemPeerVersion {
            peer_id: 1 << 63,
            counter: 2
        }])
        .is_err()
    );
}

pub fn covers(actual: &ItemVersion, required: &ItemVersion) -> bool {
    required.iter().all(|v| {
        actual
            .binary_search_by_key(&v.peer_id, |p| p.peer_id)
            .is_ok_and(|i| actual[i].counter >= v.counter)
    })
}

impl Request {
    pub fn validate(&self) -> Result<()> {
        version(&self.required_applied)?;
        let file = &self.receipt.file;
        if self.space.app_id != "trove"
            || !component(&self.space.workspace_id)
            || !component(&self.source.node_id)
            || !component(&self.target.node_id)
            || self.source.node_id == self.target.node_id
            || !uuid(&self.source.service_generation)
            || !uuid(&self.target.service_generation)
            || !uuid(&self.mount_id)
            || !uuid(&self.session_id)
            || !uuid(&self.receipt.operation_id)
            || !uuid(&self.receipt.canonical_item_id)
            || !uuid(&self.source_epoch)
            || self.receipt.catalog_revision == 0
            || self.receipt.catalog_revision > i64::MAX as u64
            || file.hash.len() != 64
            || !file
                .hash
                .bytes()
                .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
            || file.size > MAX_ITEM_FILE_BYTES
            || file.media_type.is_empty()
            || file.media_type.len() > 255
            || file.media_type.contains('\0')
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl Ready {
    pub fn verify(&self, expected: &Request) -> Result<()> {
        expected.validate()?;
        version(&self.nas_applied)?;
        if &self.request != expected
            || !covers(&self.nas_applied, &expected.required_applied)
            || self.verified_hash != expected.receipt.file.hash
            || self.verified_size != expected.receipt.file.size
            || self.verified_bytes != expected.receipt.file.size
        {
            return Err(integrity());
        }
        Ok(())
    }
}
