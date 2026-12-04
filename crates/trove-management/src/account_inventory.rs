//! Private account observations, versioned reconciliation and billing receipts.
mod attributes;
mod publication;
pub mod reader;
mod reconcile;
mod schedule;
pub(crate) mod schema;
mod store;
#[cfg(test)]
mod tests;
pub(crate) use reconcile::collection_id;
pub(crate) use schedule::PullClaim;
pub(crate) use store::BillingUpdate;

use crate::{Error, Result, api::RouteChoice};
use serde::{Deserialize, Serialize};
use trove_integration_protocol as p;
use uuid::Uuid;

const MAX_INVENTORY_ROWS: usize = 4096;
const MAX_BATCHES: u64 = 4096;
pub(crate) const MAX_COMMAND_BYTES: usize = 512 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Describe {
        account_id: Uuid,
    },
    Refresh {
        account_id: Uuid,
        collection: String,
        page_size: u32,
        route: RouteChoice,
    },
    Candidates {
        account_id: Uuid,
        collection: String,
        rows: Vec<p::InventoryObservation>,
    },
    Apply {
        batch_id: Uuid,
        base_revision: u64,
    },
    GetBatch {
        batch_id: Uuid,
    },
    Preview {
        batch_id: Uuid,
        base_revision: u64,
        after: Option<String>,
        limit: u32,
    },
    SetRule {
        account_id: Uuid,
        collection: String,
        expected_revision: u64,
        rule: Box<PublicationRule>,
    },
    GetRule {
        account_id: Uuid,
        collection: String,
    },
    ListAssociations {
        account_id: Uuid,
        collection: String,
    },
    List {
        account_id: Uuid,
        collection: String,
        after: Option<String>,
        limit: u32,
    },
    GrantRead {
        account_id: Uuid,
        collection: String,
    },
    RevokeRead {
        account_id: Uuid,
        collection: String,
    },
    ReviewCancellation {
        account_id: Uuid,
        key: p::MembershipKey,
        route: RouteChoice,
    },
    ConfirmCancellation {
        preview_id: Uuid,
        digest: String,
        reason: Option<String>,
    },
    VerifyCancellation {
        preview_id: Uuid,
        route: RouteChoice,
    },
    GetCancellation {
        preview_id: Uuid,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub command_id: Uuid,
    pub action: Action,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryDiff {
    pub added: u64,
    pub updated: u64,
    pub missing: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    Added,
    Updated,
    Missing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryChange {
    pub identity: String,
    pub kind: ChangeKind,
    pub previous: Option<p::InventoryObservation>,
    pub observed: Option<p::InventoryObservation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryPreview {
    pub batch_id: Uuid,
    pub base_revision: u64,
    pub changes: Vec<InventoryChange>,
    pub next: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchReceipt {
    pub batch_id: Uuid,
    pub account_id: Uuid,
    pub collection: String,
    pub base_revision: u64,
    pub rule_revision: u64,
    pub pages: u32,
    pub observed: u64,
    pub complete: bool,
    pub finished: bool,
    pub failure: Option<String>,
    pub diff: Option<InventoryDiff>,
    pub applied_revision: Option<u64>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationMode {
    #[default]
    Conservative,
    Mirror,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationRule {
    pub enabled: bool,
    #[serde(default)]
    pub mode: ReconciliationMode,
    pub workspace_id: String,
    pub identity_namespace: String,
    pub kind: trove_core::library::catalog::SubscriptionKind,
    pub subscription: trove_core::library::catalog::SubscriptionConfig,
    #[serde(default)]
    pub paid_only: bool,
    #[serde(default)]
    pub include_targets: std::collections::BTreeSet<String>,
    #[serde(default)]
    pub exclude_targets: std::collections::BTreeSet<String>,
    #[serde(default)]
    pub pull: Option<ScheduledPull>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledPull {
    pub interval_secs: u32,
    pub page_size: u32,
    pub route: RouteChoice,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleReceipt {
    pub account_id: Uuid,
    pub collection: String,
    pub revision: u64,
    pub rule: PublicationRule,
    pub next_pull_at_ms: Option<i64>,
    pub last_pull: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub value: p::InventoryObservation,
    pub present: bool,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observations {
    pub revision: u64,
    pub rows: Vec<Observation>,
    pub next: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancellationState {
    Reviewed,
    TermsChanged,
    PendingVerification,
    RenewalOff,
    Ended,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancellationReceipt {
    pub preview_id: Uuid,
    pub account_id: Uuid,
    pub digest: String,
    pub terms: p::CancellationTerms,
    pub confirmed_at_ms: Option<i64>,
    pub state: CancellationState,
    pub verified: Option<p::Membership>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Reply {
    Capabilities(p::Descriptor),
    Batch(BatchReceipt),
    Preview(InventoryPreview),
    Rule(Box<RuleReceipt>),
    Associations(Vec<crate::InventoryAssociationMeta>),
    Observations(Observations),
    ReadCredential(reader::ReadCredential),
    ReadRevoked,
    Cancellation(Box<CancellationReceipt>),
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    p::encode_bounded(value, MAX_COMMAND_BYTES).map_err(Error::from)
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_COMMAND_BYTES {
        return Err(Error::Capacity);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}

pub(crate) fn decode_command(bytes: &[u8]) -> Result<Command> {
    if bytes.is_empty() || bytes.len() > MAX_COMMAND_BYTES {
        return Err(Error::Invalid("bounded account inventory command required"));
    }
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let value = Command::deserialize(&mut deserializer)
        .and_then(|value| deserializer.end().map(|()| value))
        .map_err(|_| Error::Invalid("invalid account inventory command"))?;
    Ok(value)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BillingReview {
    pub access: p::AccountAccess,
    pub route: RouteChoice,
    pub receipt: CancellationReceipt,
    pub confirm: Option<(Uuid, p::Digest)>,
}

impl BillingReview {
    pub(crate) fn terms_digest(&self) -> Result<String> {
        Ok(p::digest(&(
            "account_cancellation_v1",
            self.receipt.preview_id,
            &self.access,
            &self.route,
            &self.receipt.terms,
        ))?
        .to_hex())
    }
}
