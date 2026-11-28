# Trove Integration protocol

Pure, versioned DTOs and structural validation for `trove.integration.v1` over
the existing Weft Action. This crate has no database, network client, task owner,
dispatch retry or site policy. Public file targets are `weft_plugin_sdk::Target`.

`Request` and `Response` have closed Describe, Session, Quote, Dispatch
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

## Identity and encoding

`FrozenBinding` fixes source/account UUIDs and revisions, workspace/node,
provider/artifact, selection, credential revision and capability/state formats.
Node strings preserve the existing `owner-*` component identity. Credential
bytes remain in private Action.context; RequestEnvelope binds their exact
context digest. Source and selection remain typed, formatted bytes: providers
interpret them, not generic actors. `binding.selection_digest` is the digest of
the raw selection bytes, avoiding a circular dependency on StatePart.scope.
External operations require the authenticated remote account. Session and external
operations use a one-time Source. The v1 binding digest includes the explicit
null subscription and association fields in its canonical JSON.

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
| Selected cross-provider producer material | `material_origin_scope(&MaterialOrigin)` |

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

The tests in `tests/contracts.rs` exercise canonical envelopes, source-bound execution
and consent with the exact quote, request and confirmation digests.
