use crate::{Digest, Execution, StatePart};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use weft_plugin_sdk::Target;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadPin {
    pub slot: u16,
    pub scope_id: Uuid,
    pub old_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunPin {
    pub run_id: Uuid,
    pub binding_digest: Digest,
    pub heads: Vec<HeadPin>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageKey {
    pub lane: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StateRead {
    Header,
    Point {
        set: String,
        key: String,
    },
    KeysetPage {
        set: String,
        after: Option<u64>,
        limit: u16,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PageRead {
    Header,
    Point { index: u32 },
    KeysetPage { after: Option<u32>, limit: u16 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RecordRead {
    Point {
        ordinal: u64,
    },
    KeysetPage {
        after: Option<u64>,
        limit: u16,
    },
    OnPage {
        page: PageKey,
        after: Option<u64>,
        limit: u16,
    },
    SourceKey {
        key: String,
        after: Option<u64>,
        limit: u16,
    },
    Candidate {
        head: u16,
        read: StateRead,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case", deny_unknown_fields)]
pub enum EvidenceRead {
    OldCheckpoint { head: HeadPin, read: StateRead },
    RunPage { page: PageKey, read: PageRead },
    RunRecord { read: RecordRead },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceRequest {
    pub run_id: Uuid,
    pub binding_digest: Digest,
    pub pending_step: u64,
    pub read: EvidenceRead,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateEntry {
    pub head: u16,
    pub set: String,
    pub ordinal: u64,
    pub key: String,
    pub value: StatePart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PagePart {
    pub page: PageKey,
    pub index: u32,
    pub value: StatePart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageSeal {
    pub page: PageKey,
    pub part_count: u32,
    pub first_record: u64,
    pub record_count: u64,
    pub digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageManifest {
    pub page: PageKey,
    pub stored_parts: u32,
    pub stored_records: u64,
    pub sealed: Option<PageSeal>,
}

/// Occurrence ordinal is separate from the provider's stable source key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordRow {
    pub ordinal: u64,
    pub page: PageKey,
    pub position: u32,
    pub source_key: String,
    pub source_version: String,
    pub metadata: StatePart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EvidenceRef {
    Page {
        page: PageKey,
        part: u32,
        digest: Digest,
    },
    Record {
        ordinal: u64,
        digest: Digest,
    },
    Candidate {
        head: u16,
        ordinal: u64,
        digest: Digest,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PreparedOutcome {
    Publish {
        target: Target,
    },
    MetadataOnly {
        evidence: EvidenceRef,
    },
    ExcludedByPolicy {
        reason: StatePart,
        evidence: EvidenceRef,
    },
    VerifiedMissing {
        evidence: EvidenceRef,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub record: u64,
    pub outcome: PreparedOutcome,
}

/// Host-only projection of an exact durable weft-ingest result, saved before compact.
/// The storage adapter must check the original request/terminal receipt. This
/// DTO is not an authority to mint receipts and never occurs in ScanStep output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedProof {
    pub version: u32,
    pub namespace: String,
    pub command_id: String,
    pub request_digest: Digest,
    pub target_key: String,
    pub publication_scope: String,
    pub canonical_id: String,
    pub object_revision: u64,
    pub item_id: String,
    pub source_version: String,
    pub intent_digest: Digest,
    pub kind: PublishedKind,
    pub file: Option<PublishedFile>,
    pub effect: PublicationEffect,
    pub item_receipt: Option<ItemReceiptProof>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishedKind {
    Folder,
    File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationEffect {
    Created,
    Updated,
    Unchanged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedFile {
    pub hash: String,
    pub size: u64,
    pub media_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemReceiptProof {
    pub durable: bool,
    pub applied: bool,
    pub duplicate: bool,
    pub batch_id: String,
    pub sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[allow(
    clippy::large_enum_variant,
    reason = "Bounded historical proof stays a direct public DTO"
)]
pub enum RecordedOutcome {
    Published {
        proof: PublishedProof,
    },
    MetadataOnly {
        evidence: EvidenceRef,
    },
    ExcludedByPolicy {
        reason: StatePart,
        evidence: EvidenceRef,
    },
    VerifiedMissing {
        evidence: EvidenceRef,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[allow(
    clippy::large_enum_variant,
    reason = "Bounded typed evidence rows retain direct public payload types"
)]
pub enum EvidenceRow {
    HeadHeader {
        head: u16,
        value: StatePart,
    },
    StateEntry {
        entry: StateEntry,
    },
    PageHeader {
        page: PageManifest,
    },
    PagePart {
        part: PagePart,
    },
    Record {
        row: RecordRow,
        decision: Option<Decision>,
        outcome: Option<RecordedOutcome>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PageEnd {
    More { after: u64 },
    End,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[allow(
    clippy::large_enum_variant,
    reason = "Bounded point and page results retain direct public payload types"
)]
pub enum EvidenceResult {
    Missing,
    Found {
        row: EvidenceRow,
    },
    Page {
        rows: Vec<EvidenceRow>,
        end: PageEnd,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceReply {
    pub request: EvidenceRequest,
    pub result: EvidenceResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateSeal {
    pub head: u16,
    pub header: StatePart,
    pub entry_count: u64,
    pub entries_digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateHeader {
    pub head: u16,
    pub value: StatePart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedSeal {
    pub page_count: u32,
    pub record_count: u64,
    pub records_and_decisions_digest: Digest,
    pub candidates: Vec<CandidateSeal>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ScanNext {
    Continue,
    ReadEvidence { request: EvidenceRequest },
    Prepared { seal: PreparedSeal },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanStepRequest {
    pub execution: Execution,
    pub run: RunPin,
    pub step: u64,
    pub previous_digest: Digest,
    pub continuation: Option<StatePart>,
    pub evidence: Option<EvidenceReply>,
    #[serde(deserialize_with = "required_run_input")]
    pub run_input: Option<StatePart>,
}

fn required_run_input<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<StatePart>, D::Error> {
    Option::<StatePart>::deserialize(deserializer)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanStepResponse {
    pub run_id: Uuid,
    pub binding_digest: Digest,
    pub step: u64,
    pub previous_digest: Digest,
    pub page_part: Option<PagePart>,
    pub seal_page: Option<PageSeal>,
    pub records: Vec<RecordRow>,
    pub decisions: Vec<Decision>,
    pub candidate_entries: Vec<StateEntry>,
    pub candidate_headers: Vec<CandidateHeader>,
    pub continuation: Option<StatePart>,
    pub next: ScanNext,
}
