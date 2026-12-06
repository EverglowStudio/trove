//! Management commands embed the one shared Integration protocol. Selection,
//! confirmation, dispatch, inspection and publication are separate commands.
use crate::api::RouteChoice;
use serde::{Deserialize, Serialize};
use trove_integration_protocol as wire;
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectOperation {
    pub command_id: Uuid,
    pub operation: wire::OperationRef,
    pub execution: wire::Execution,
    pub selection: wire::SelectedMaterial,
}

/// Per-call context is private and deliberately has no Debug implementation.
#[derive(Clone)]
pub struct QuoteOperation {
    pub command_id: Uuid,
    pub operation_id: Uuid,
    pub expected_revision: u64,
    pub route: RouteChoice,
    pub context: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfirmOperation {
    pub command_id: Uuid,
    pub operation_id: Uuid,
    pub expected_revision: u64,
    pub accept_exact_request: bool,
    pub consent: wire::Consent,
}

#[derive(Clone)]
pub struct DispatchOperation {
    pub command_id: Uuid,
    pub operation_id: Uuid,
    pub expected_revision: u64,
    pub confirmation_id: Uuid,
    pub route: RouteChoice,
    pub context: Vec<u8>,
}

#[derive(Clone)]
pub struct InspectOperation {
    pub command_id: Uuid,
    pub operation_id: Uuid,
    pub expected_revision: u64,
    pub route: RouteChoice,
    pub context: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelOperation {
    pub command_id: Uuid,
    pub operation_id: Uuid,
    pub expected_revision: u64,
}

#[derive(Clone)]
pub struct PublishOperation {
    pub command_id: Uuid,
    pub operation_id: Uuid,
    pub expected_revision: u64,
    pub ready_digest: wire::Digest,
    pub publication_scope: String,
    pub parent_item_id: Option<String>,
    pub name: String,
    pub max_file_bytes: u64,
    pub route: RouteChoice,
    pub context: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationPage {
    pub source_id: Uuid,
    pub after: Option<Uuid>,
    pub limit: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationReceipt {
    pub command_id: Uuid,
    pub operation: wire::OperationRef,
    pub binding: wire::FrozenBinding,
    pub selection: wire::SelectedMaterial,
    pub revision: u64,
    pub state: wire::ExternalState,
    pub quote: Option<wire::QuoteProposal>,
    pub consent: Option<wire::Consent>,
    pub last_dispatch: Option<Uuid>,
    pub accepted: Option<wire::AcceptedReference>,
    pub observation: Option<wire::InspectExternalResponse>,
    pub publication: Option<OperationPublication>,
    pub cancel_requested: bool,
    pub locally_drained: bool,
    /// GetOperation only. Command history retains its original receipt bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_dispatch_diagnostic: Option<DispatchDiagnostic>,
}

/// A bounded public projection, never provider material or retry authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchDiagnostic {
    pub state: wire::ExternalState,
    pub reason: Option<DispatchReason>,
    pub http_status: Option<u16>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchReason {
    Accepted,
    NeedConfirm,
    Rejected,
    Cancelled,
    TransportSetup,
    InvalidInput,
    InvalidContextBeforeExecute,
    Transport,
    Unreadable,
    CancelledAfterSend,
    AmbiguousResponse,
    LostCompletion,
    InvalidCompletion,
    RecoveredFence,
    InvalidJson,
    InvalidTaskShape,
    SourceMismatch,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Operations {
    pub operations: Vec<OperationReceipt>,
    pub next: Option<Uuid>,
}

/// Verified delegated catalog owner derived from a host-checked selection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DelegatedPublicationOwner {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_key: Option<String>,
}

/// Original weft-ingest request and per-target proof, retained before compaction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationPublication {
    pub request: weft_ingest::jobs::SubmitJob,
    pub ready: wire::ReadyVersion,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<trove_core::library::views::ProviderViewSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<DelegatedPublicationOwner>,
    pub job: Option<weft_ingest::jobs::JobRecord>,
    pub proof: Option<weft_ingest::jobs::TargetSnapshot>,
    pub completed: Option<weft_ingest::jobs::CompletedJobReceipt>,
}
