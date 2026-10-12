//! Durable local retention obligations and bounded progress on the original binding.
//! Historical receipts never replace a fresh exact-byte Ensure operation.
pub(crate) mod admission;
mod persistence;
mod projection;
mod saves;
pub(crate) mod schema;
mod validation;

use super::{FixedArtifact, PlacementKey};
use crate::{ManagementStore, Result};
pub use admission::RetentionRun;
use futures::future::BoxFuture;
pub(crate) use saves::validate_saves;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
pub use validation::covers;
use weft_storage::items::{ItemFile, ItemVersion};

/// The original E/job and this save node, never a process generation or task ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionKey {
    pub placement: PlacementKey,
    pub target_node_id: String,
}

/// No locator, bearer token, site credential, or provider invocation is carried.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionRequest {
    pub artifact: FixedArtifact,
    pub save_node_ids: Vec<String>,
    pub target_node_id: String,
    pub space_epoch: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RetentionPhase {
    Intent,
    Receiving,
    Verifying,
    Retained,
    Failed,
    Cancelled,
}

/// Bounded, input-free error categories; the first failure survives retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RetentionFailure {
    Conflict,
    PermissionDenied,
    Unauthenticated,
    NotFound,
    Unavailable,
    DeadlineExceeded,
    Integrity,
    Capacity,
    Cancelled,
    Storage,
}

/// Returned only after exact CAS verification and the local retention commit.
/// The revision fences this verification; it is not a new task or process ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionReceipt {
    pub key: RetentionKey,
    pub request_digest: String,
    pub retained_revision: u64,
    pub item_id: String,
    pub file: ItemFile,
    pub space_epoch: String,
    pub applied: ItemVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionRecord {
    pub request: RetentionRequest,
    pub request_digest: String,
    pub revision: u64,
    pub phase: RetentionPhase,
    /// A past commitment remains recorded even when a later recheck fails.
    pub retained: Option<RetentionReceipt>,
    pub first_error: Option<RetentionFailure>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SaveState {
    Pending,
    Ensuring,
    Retained,
    Failed,
    Cancelled,
}

/// Stored only in E's original file binding, in the canonical save-set order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveTargetState {
    pub node_id: String,
    pub state: SaveState,
    pub request_digest: Option<String>,
    pub receipt: Option<RetentionReceipt>,
    pub first_error: Option<RetentionFailure>,
}

/// Receiver work is owned and joined by the existing Management admission.
pub trait RetentionWorker: Send + Sync {
    fn retain(
        &self,
        store: ManagementStore,
        record: RetentionRecord,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>>;
}
