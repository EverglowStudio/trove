# Trove Integration protocol

Pure, versioned DTOs and structural validation for `trove.integration.v1` over
the existing Weft Action. This crate has no database, network client, task owner,
dispatch retry or site policy. Public file targets are `weft_plugin_sdk::Target`.

`Request` and `Response` have closed Describe, Session, ScanStep, Quote, Dispatch
and InspectExternal alternatives. Envelope and capability version are 1. A
descriptor binds provider/artifact, canonical object/account formats and the
formats of each supported capability. File-only plugins need no descriptor.
Unknown versions, capabilities and formats fail without a fallback.

Use `encode_request`/`decode_request`, `encode_response`/`decode_response` and
`validate_request`/`validate_response`; decoding alone checks encoding/version,
not the descriptor or durable state. The SDK always performs both checks.
Integration payloads are at most 512 KiB encoded; individual state fragments are
at most 64 KiB raw. External material is at most 32 KiB raw, with the complete
proposal/selection/result additionally capped at 32 KiB encoded. The original
whole Action remains at most 1 MiB including Invocation and private context.
Read/write batches and combined records/decisions/candidate entries/headers are
at most 128 rows. Excess is an error; no truncation or larger timeout is implied.

## Identity and encoding

`FrozenBinding` fixes source/account UUIDs and revisions, workspace/node,
provider/artifact, selection, credential revision and capability/state formats.
Node strings preserve the existing `owner-*` component identity. Credential
bytes remain in private Action.context; RequestEnvelope binds their exact
context digest. Source and selection remain typed, formatted bytes: providers
interpret them, not generic actors. `binding.selection_digest` is the digest of
the raw selection bytes, avoiding a circular dependency on StatePart.scope.
Scan may omit a remote account; external operations require one. No Session
capability is fabricated for a scan-only provider.

`digest` uses compact declaration-order JSON and BLAKE3; byte fields are canonical
standard base64. This closed schema has no map or floating-point fields. Generic
Serialize callers must supply deterministic types, not arbitrary HashMaps.
`digest_bytes` hashes exact bytes. `Digest::from_hex` projects an existing weft-ingest
hex digest without rehashing it. These are content/correlation digests, not
signatures, authenticated upstream facts or proof of durable effects.

`StatePart::new` and `Material::new` set format, scope, raw length and raw digest;
`validate(expected_scope)` rechecks all of them. Debug omits payloads.

| Data | Scope helper |
| --- | --- |
| Execution source/selection; external quote/confirmation/result | `binding_digest(&FrozenBinding)` |
| Continuation, page parts, record metadata, per-run exclusion reason | `run_scope(&RunPin)` |
| Old/candidate head headers and entries | `head_scope(&HeadPin)` |
| Selected cross-provider producer material | `material_origin_scope(&MaterialOrigin)` |

Head scope hashes only its domain and scope_id, so it survives run IDs,
credential changes and head revisions. The actor owns the immutable mapping
from configuration/artifact/selection to scope_id. Old revision is still checked
when reading or committing; a stable digest does not replace the SQL fence.

## Scan acceptance

Occurrence ordinals are distinct from nonunique canonical source keys. Decisions
may arrive after records. `candidate_headers` allows the first high bound and
first observed rows to be accepted in one transaction. Candidate entries are
incremental rows; Prepared seals may cover a subset of pinned heads or none.
Omitted heads preserve their previous revision/initialization. The actor checks
all old head pins at commit and never interprets feed/time/message-ID policy.

`ScanNext::ReadEvidence` contains exactly one pending request. `pending_step` is
the step that emitted it; the exact request is answered at step+1. Only
OldCheckpoint, RunPage and RunRecord are available. Point results distinguish
Missing/Found; keyset results have explicit More/End. More requires nonempty,
strictly increasing rows and the last returned ordinal as its next cursor.
Candidate reads live under RunRecord. Old checkpoint revision and rows must be
read under one product lock/transaction; the DTO cannot certify that SQL fact.

`PageDigest` folds ordered parts and ordered records independently, so step
interleaving cannot change a seal. `CandidateDigest` folds entries by head and
ordinal; `new(head)?.finish()?` is the canonical empty-set digest.
`PreparedDigest` folds final `(RecordRow, Decision)` pairs by occurrence ordinal,
after all decisions exist. Their serializable bounded accumulators may be saved
with accepted rows. Use these helpers on both sides; initial domain hashes and
the count-bearing fold/finalization are defined once in `src/fold.rs`.

The actor checks immutable accepted rows, full logical page ranges, candidate
sets/header seals, pending-request equality, total provider budgets and complete
outcomes in its accepting transaction. Prepared is not Committed. The protocol
does not provide a second workflow interpreter or publisher.

PublishedProof is host-only evidence read from an original weft-ingest job target before
compaction. It preserves original JobKey/request digest, canonical identity,
intent_digest, publication revision/file/effect and optional real Item receipt.
Pure reuse permits no Item receipt. It is checked against the persisted Publish
decision target, whose detail version can differ from the immutable observation
version. No ScanStep output can declare Published; never substitute a current
publication-object lookup for the historical target receipt.

## External operations

Quote may carry an original NeedConfirmReceipt to obtain new provider-generated
request and confirmation materials. The actor never changes a site body.
`quote.operation_revision == consent.operation_revision <= dispatch.expected_revision`;
the fence revision is expected+1. Quote, request, confirmation, consent, operation
and prior confirmation digests are exact. The actor creates consent and the
durable fence; a structurally valid DTO does not grant dispatch authority.

Only typed ExecuteNotStarted evidence can produce NotSent. Outer RPC errors,
timeouts and cancellation cannot establish it. InspectExternal uses the exact
AcceptedReference; ReadyVersion carries a pinned file Target for a subsequent
weft-ingest import, not a CAS or publication receipt. Persistence, reconciliation,
Unknown retention and node ownership belong to Management.

Contract sources are in `tests/contracts.rs`. They were prepared source-only;
build, execution and product verification are separate central work.
