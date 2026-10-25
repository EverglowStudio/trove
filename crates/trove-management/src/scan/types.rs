use super::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Immutable product command. Credentials and route leases are never stored.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareScan {
    pub command_id: Uuid,
    pub scope_id: Uuid,
    pub execution: protocol::Execution,
    pub heads: Vec<HeadPin>,
    pub max_file_bytes: u64,
    #[serde(deserialize_with = "required_run_input")]
    pub run_input: Option<StatePart>,
}

fn required_run_input<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<StatePart>, D::Error> {
    Option::<StatePart>::deserialize(deserializer)
}

/// Ephemeral call options shared by observation and explicit publication.
#[derive(Clone)]
pub struct ScanCall {
    pub route: crate::api::RouteChoice,
    pub context_json: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanState {
    Observing,
    Prepared,
    Publishing,
    Committed,
    Interrupted,
    Cancelled,
}
impl ScanState {
    pub(crate) fn parse(value: &str) -> Result<Self> {
        match value {
            "observing" => Ok(Self::Observing),
            "prepared" => Ok(Self::Prepared),
            "publishing" => Ok(Self::Publishing),
            "committed" => Ok(Self::Committed),
            "interrupted" => Ok(Self::Interrupted),
            "cancelled" => Ok(Self::Cancelled),
            _ => Err(Error::Schema),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanDetails {
    Full,
    Archiving,
    Archived,
}
impl ScanDetails {
    pub(crate) fn parse(value: &str) -> Result<Self> {
        match value {
            "full" => Ok(Self::Full),
            "archiving" => Ok(Self::Archiving),
            "archived" => Ok(Self::Archived),
            _ => Err(Error::Schema),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommittedHead {
    pub slot: u16,
    pub scope_id: Uuid,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scan {
    pub command_id: Uuid,
    pub request_digest: String,
    pub state: ScanState,
    pub details: ScanDetails,
    pub revision: u64,
    pub step: u64,
    pub pages: u64,
    pub records: u64,
    pub outcomes: u64,
    pub cancel_requested: bool,
    pub committed_heads: Vec<CommittedHead>,
}

/// Original frozen intent and actual weft-ingest record, independent of the submit marker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanPublication {
    pub scan: Scan,
    pub record_ordinal: u64,
    pub request: Option<weft_storage::jobs::SubmitJob>,
    pub request_digest: Option<String>,
    pub submission_recorded: bool,
    pub job: Option<weft_storage::jobs::JobRecord>,
    /// Opt-in live keyset page, present only for a Full job. An empty page ends
    /// this read; continue a nonempty page after its last key.
    pub targets: Option<Vec<ScanPublicationTarget>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanPublicationTargetPage {
    pub after: String,
    pub limit: u16,
}
impl ScanPublicationTargetPage {
    pub(crate) fn validate(&self) -> Result<()> {
        page_limit(self.limit)?;
        // Match the existing weft-ingest target keyset bound.
        if self.after.len() > 64 || self.after.contains('\0') {
            return Err(Error::Invalid("scan publication target cursor"));
        }
        Ok(())
    }
}

/// Bounded facts only; weft-ingest targets have no independent state enum.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanPublicationTarget {
    pub key: String,
    pub size: Option<u64>,
    pub staged_bytes: u64,
    pub directory: bool,
    pub enumerated: bool,
    pub sealed: bool,
    pub has_intent: bool,
    pub published: bool,
}
impl From<weft_storage::jobs::TargetSnapshot> for ScanPublicationTarget {
    fn from(target: weft_storage::jobs::TargetSnapshot) -> Self {
        Self {
            key: target.key,
            size: target.source.size,
            staged_bytes: target.staged_bytes,
            directory: target.source.directory,
            enumerated: target.enumerated,
            sealed: target.sealed,
            has_intent: target.intent.is_some(),
            published: target.publication.is_some(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub scope_id: Uuid,
    pub revision: u64,
    pub header: Option<StatePart>,
    pub entry_count: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceObject {
    pub target_key: String,
    pub publication_scope: String,
    pub canonical_id: String,
    pub source_id: Uuid,
    pub item_id: Option<String>,
    pub object_revision: Option<u64>,
    pub source_version: String,
    pub publication_ref: Option<weft_storage::jobs::PublicationRef>,
}

/// The original exact weft-ingest target result, independent of its later compaction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PublicationProof {
    pub projection: PublishedProof,
    pub target: weft_storage::jobs::TargetSnapshot,
    pub terminal: weft_storage::jobs::CompletedJobReceipt,
    pub source: weft_storage::jobs::SourceTarget,
    pub intent: weft_storage::jobs::PublishIntent,
    pub publication: weft_storage::jobs::PublicationReceipt,
    pub edge_id: Option<String>,
}

/// Only stable identity dimensions enter a head scope. Credential and record
/// revisions fence a run, but do not manufacture a new source object identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ScopeIdentity {
    pub workspace_id: String,
    pub node_id: String,
    pub provider: ProviderIdentity,
    pub source_id: Uuid,
    pub account_id: Uuid,
    pub association_id: Option<Uuid>,
    pub subscription_id: Option<Uuid>,
    pub remote_account: Option<TypedRef>,
    pub selection_digest: Digest,
    pub identity_format: Format,
    pub capability_version: u32,
    pub state_format: Format,
    pub source_digest: Digest,
}
impl ScopeIdentity {
    pub(crate) fn from_execution(execution: &protocol::Execution) -> Self {
        let b = &execution.binding;
        Self {
            workspace_id: b.workspace_id.clone(),
            node_id: b.node_id.clone(),
            provider: b.provider.clone(),
            source_id: b.source.id,
            account_id: b.account.id,
            association_id: b.association.as_ref().map(|r| r.id),
            subscription_id: b.subscription.as_ref().map(|r| r.id),
            remote_account: b.remote_account.as_ref().map(|r| r.reference.clone()),
            selection_digest: b.selection_digest,
            identity_format: b.identity_format.clone(),
            capability_version: b.capability_version,
            state_format: b.state_format.clone(),
            source_digest: execution.source.digest,
        }
    }
}
