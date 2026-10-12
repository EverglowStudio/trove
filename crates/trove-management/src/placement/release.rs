//! One-object recovery facts on the original placement binding.
//! Historical receipts and this journal never authorize another removal.
#[cfg(test)]
mod contracts;
mod obligations;
mod persistence;
mod recovery;

pub use persistence::ReleaseTransaction;
pub use recovery::{PreparedRecovery, PreparedRecoveryTransaction, RecoveryOutcome};

use super::{PlacementKey, PlacementSnapshot, PublishedFile, retention::*};
use crate::{Error, ManagementStore, Result};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use weft_core::files::{FileUse, Manifest};
use weft_storage::Store;

pub const OBLIGATION_LIMIT: u32 = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Refusal {
    TargetsNotFresh,
    LocalRetention,
    Selected,
    SharedReference,
    RecoveryObligation,
    Busy,
    Conflict,
    CoverageUnproven,
    RecoveryRequired,
    Integrity,
    Storage,
    Cancelled,
    Closed,
    Capacity,
}

impl Refusal {
    pub fn error(self) -> Error {
        match self {
            Self::Capacity => Error::Capacity,
            Self::Closed => Error::Closed,
            Self::Cancelled => Error::Ingest(weft_ingest::Error::Cancelled),
            Self::Conflict => Error::Conflict,
            Self::TargetsNotFresh => Error::Evidence("release targets are not freshly retained"),
            Self::LocalRetention => Error::Evidence("release has a local retention obligation"),
            Self::Selected => Error::Evidence("release file is locally selected"),
            Self::SharedReference => Error::Evidence("release hash has another reference"),
            Self::RecoveryObligation => Error::Evidence("release hash has recovery work"),
            Self::Busy => Error::Evidence("release CAS is busy"),
            Self::CoverageUnproven => Error::Evidence("release coverage is unproven"),
            Self::RecoveryRequired => Error::Evidence("release requires exact object recovery"),
            Self::Integrity => Error::Evidence("release exact object integrity failed"),
            Self::Storage => Error::Evidence("release storage did not settle"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ReleaseState {
    Pending,
    Prepared(Box<ReleaseRecord>),
    Released(Box<ReleaseRecord>),
}

/// Hash/size identify the exact two CAS names and expected content. Filesystem
/// descriptors and current inode checks belong to the live exclusive guard;
/// no saved inode, prior absence, or receipt can authorize a recreated copy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseRecord {
    pub key: PlacementKey,
    pub placement_digest: String,
    pub p12_digest: String,
    pub output: PublishedFile,
    pub space_epoch: String,
    pub receipts: Vec<RetentionReceipt>,
    pub first_error: Option<Refusal>,
    pub last_refusal: Option<Refusal>,
}

impl ReleaseRecord {
    /// The caller must have just awaited Ensure for every record. This method
    /// checks identities only; it cannot turn Get/history into fresh evidence.
    pub fn from_ensures(
        placement: &PlacementSnapshot,
        space_epoch: String,
        records: Vec<RetentionRecord>,
    ) -> Result<Self> {
        let artifact = placement.artifact().ok_or(Error::Conflict)?;
        if records.len() != placement.intent.save_node_ids.len() {
            return Err(Refusal::TargetsNotFresh.error());
        }
        let mut receipts = Vec::with_capacity(records.len());
        for (node, record) in placement.intent.save_node_ids.iter().zip(records) {
            let request = RetentionRequest {
                artifact: artifact.clone(),
                save_node_ids: placement.intent.save_node_ids.clone(),
                target_node_id: node.clone(),
                space_epoch: space_epoch.clone(),
            };
            if record.request != request || record.request_digest != request.digest()? {
                return Err(Error::Conflict);
            }
            receipts.push(record.current_receipt()?.clone());
        }
        let record = Self {
            key: placement.intent.key.clone(),
            placement_digest: placement.placement_digest.clone(),
            p12_digest: placement.p12_digest.clone(),
            output: artifact.output.clone(),
            space_epoch,
            receipts,
            first_error: match &placement.release {
                ReleaseState::Prepared(record) => record.first_error,
                _ => None,
            },
            last_refusal: None,
        };
        record.validate(placement)?;
        Ok(record)
    }

    pub fn manifest(&self) -> Manifest {
        Manifest {
            hash: self.output.file.hash.clone(),
            size: self.output.file.size,
        }
    }

    pub fn refuse(&mut self, reason: Refusal) {
        self.first_error.get_or_insert(reason);
        self.last_refusal = Some(reason);
    }

    pub fn validate(&self, placement: &PlacementSnapshot) -> Result<()> {
        let artifact = placement.artifact().ok_or(Error::Schema)?;
        if self.key != placement.intent.key
            || self.placement_digest != placement.placement_digest
            || self.p12_digest != placement.p12_digest
            || self.output != artifact.output
            || self.receipts.len() != placement.intent.save_node_ids.len()
            || !(1..=super::MAX_SAVE_NODES).contains(&self.receipts.len())
            || placement
                .intent
                .save_node_ids
                .windows(2)
                .any(|v| v[0] >= v[1])
        {
            return Err(Error::Schema);
        }
        self.manifest().validate().map_err(|_| Error::Schema)?;
        for (node, receipt) in placement.intent.save_node_ids.iter().zip(&self.receipts) {
            receipt.validate(&RetentionRequest {
                artifact: artifact.clone(),
                save_node_ids: placement.intent.save_node_ids.clone(),
                target_node_id: node.clone(),
                space_epoch: self.space_epoch.clone(),
            })?;
        }
        if self.last_refusal.is_some() && self.first_error.is_none() {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

pub(crate) fn validate(placement: &PlacementSnapshot) -> Result<()> {
    match &placement.release {
        ReleaseState::Pending => Ok(()),
        ReleaseState::Prepared(record) => record.validate(placement),
        ReleaseState::Released(record) => {
            record.validate(placement)?;
            if record.last_refusal.is_some() {
                return Err(Error::Schema);
            }
            Ok(())
        }
    }
}

pub(crate) fn phase(placement: Option<&PlacementSnapshot>) -> Option<&'static str> {
    placement.map(|p| match &p.release {
        ReleaseState::Pending => "pending",
        ReleaseState::Prepared(_) => "prepared",
        ReleaseState::Released(_) => "released",
    })
}

/// Trusted same-Owner boundary, like PlacementProcessor. Admission transfers a
/// required guard into the actual owned future, never into its observer.
pub trait ReleaseWorker: Send + Sync {
    fn release(
        &self,
        store: ManagementStore,
        platform: Arc<Store>,
        placement: PlacementSnapshot,
        file_use: FileUse,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<()>>;
}
