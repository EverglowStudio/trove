use crate::{Digest, Execution, Material, ProviderIdentity, RecordRef, TypedRef};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use weft_plugin_sdk::Target;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationRef {
    pub id: Uuid,
    pub key: TypedRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterialOrigin {
    pub provider: ProviderIdentity,
    pub source: RecordRef,
    pub account: RecordRef,
    pub selection_id: Uuid,
}

/// One explicit selection from a producer's bounded material. The receiving
/// provider validates its original schema, ownership, batch and selected key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedMaterial {
    pub origin: MaterialOrigin,
    pub selected: TypedRef,
    pub material: Material,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuoteRequest {
    pub execution: Execution,
    pub operation: OperationRef,
    pub operation_revision: u64,
    pub selection: SelectedMaterial,
    pub previous_confirmation: Option<NeedConfirmReceipt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuoteProposal {
    pub binding_digest: Digest,
    pub operation: OperationRef,
    pub operation_revision: u64,
    pub quote_id: Uuid,
    pub selection_digest: Digest,
    pub request: Material,
    pub request_digest: Digest,
    pub confirmation: Material,
    pub previous_confirmation: Option<Digest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuoteResponse {
    pub proposal: QuoteProposal,
}

/// A projection of durable user consent, not authority created by the SDK.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Consent {
    pub confirmation_id: Uuid,
    pub operation_revision: u64,
    pub quote_digest: Digest,
    pub request_digest: Digest,
    pub confirmation_digest: Digest,
    pub previous_confirmation: Option<Digest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchCorrelation {
    pub binding_digest: Digest,
    pub operation: OperationRef,
    pub expected_revision: u64,
    pub fence_revision: u64,
    pub fence_id: Uuid,
    pub quote_id: Uuid,
    pub quote_digest: Digest,
    pub request_digest: Digest,
    pub consent_digest: Digest,
    pub previous_confirmation: Option<Digest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchRequest {
    pub execution: Execution,
    pub quote: QuoteProposal,
    pub consent: Consent,
    pub dispatch: DispatchCorrelation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NeedConfirmReceipt {
    pub dispatch: DispatchCorrelation,
    pub receipt: Material,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum NotSentProof {
    ExecuteNotStarted { evidence: Material },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DispatchOutcome {
    Accepted {
        reference: TypedRef,
        receipt: Material,
    },
    NeedConfirm {
        receipt: Material,
    },
    Rejected {
        receipt: Material,
    },
    NotSent {
        proof: NotSentProof,
    },
    Unknown {
        evidence: Option<Material>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchResponse {
    pub dispatch: DispatchCorrelation,
    pub outcome: DispatchOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedReference {
    pub dispatch: DispatchCorrelation,
    pub reference: TypedRef,
    pub receipt_digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectExternalRequest {
    pub execution: Execution,
    pub accepted: AcceptedReference,
}

/// Immutable input to a subsequent weft-ingest import, never a CAS/publication receipt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadyVersion {
    pub reference: TypedRef,
    pub target: Target,
    pub observation: Material,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[allow(
    clippy::large_enum_variant,
    reason = "The bounded ReadyVersion carries the original public SDK Target"
)]
pub enum InspectExternalOutcome {
    Pending { observation: Material },
    Ready { version: ReadyVersion },
    Rejected { observation: Material },
    Unknown { observation: Option<Material> },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectExternalResponse {
    pub accepted: AcceptedReference,
    pub outcome: InspectExternalOutcome,
}

/// Persisted actor states. The protocol implements no state transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalState {
    Selected,
    Quoted,
    DispatchFenced,
    Accepted,
    NeedConfirm,
    Rejected,
    NotSent,
    Unknown,
    Withdrawn,
}
