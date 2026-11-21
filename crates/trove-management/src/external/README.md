# External operations

This source module is the node-owned Management executor for the shared Trove
Integration ExternalOperation capability. It consumes the same protocol and SDK
as Scan, and the original Management admission, Failure, account credentials,
network routes, PluginHandle and IngestRuntime. It has no provider-name branches.

## Durable facts and commands

`api.rs` contains the Management commands/receipts, embedding the shared protocol
DTOs. The nine methods are Select, Quote, Confirm, Dispatch, Get, List, Cancel,
Inspect and PublishOperation. Their protobuf/CLI projections are wiring artifacts
for the existing Management service. Invocation-local context remains private;
opaque provider material is bounded, scoped and digest checked.

The five SeaORM entities are external operation, command, dispatch, source guard
and account gate. They are created only in the final Management2 schema. Shared
schema/version/identity/credential changes are supplied by their existing owners.
No old schema, migration, automatic recovery, or site-specific table is accepted.

Selected does not authorize payment. Quote stores a proposal at the resulting row
revision. Confirm persists independent explicit consent, command provenance and
timestamp, and advances the row. Consent still names the exact quote revision,
request/confirmation digests and any original NeedConfirm receipt. Dispatch compares
the current revision and all bindings, then commits its fence before calling the
provider. Only that transaction's returned in-memory request grants one send.
Replaying its command never grants another send. A unique confirmation index and
persistent canonical source guard prevent a new operation from bypassing a fence.

The nine states are the public ExternalState enum. NotSent requires new quote and
consent. NeedConfirm allows another explicitly confirmed request tied to its original
receipt. Unknown never retries, adopts an inventory candidate, or releases the guard.
Cancel records intent and drains admitted work; it never rewrites a known remote
result to Withdrawn. The plugin interprets upstream IDs, prices, confirmation fields,
HTTP and Browser data. Action supplies transport and owned cleanup, not business state.

## Ownership and publication

All public runtime methods enter synchronous Management admission before waiting
for SQL, a plugin, or a route. Dropping a caller does not drop the owned worker.
The shared close hunk stops admission, drains Scan and External, then closes Ingest
and normal executions. The original first Failure survives cleanup failures.

Inspect uses only the stored AcceptedReference. Publish persists a weft-ingest SubmitJob
with expected_root=Some(exact ReadyVersion id/kind/version/size), then uses the
original job key and request digest. Ingest prepares context after its real claim;
RoutePermit remains retained through RunHandle::wait and owned cleanup. The original
TargetSnapshot's source, intent, item/edge and PublicationReceipt are saved before
compaction. Latest publication-object state is never substituted for that proof.

## Offline maintenance and bounds

`check_offline(&impl ConnectionTrait)` derives the local node from weft-ingest metadata and
rejects DispatchFenced. `check_recoverable(db,node)` accepts only legal local fences.
`recover_in_transaction(&DatabaseTransaction,node)` consumes the caller's metadata
lock/transaction and writes those fences to Unknown without HTTP or plugin work.
It does not open, commit, or close a connection. The sole ManagementStore wrapper
and the host's writer/source/host exclusion remain required.

weft-ingest borrowed point readers verify original job identity/digest and retained proofs
on the same connection/transaction. A plan saved before Submit may be NotFound only
when it has no saved job/proof/completion. Full jobs retain exact target proof;
Compacting/Compacted use the original bounded completed receipt plus locally saved
proof and do not require already removed target details.

Limits are 4096 operations/guards/account gates, 32768 durable commands/dispatches,
128 active workers and page entries, 32 KiB encoded durable fragments, 64 KiB
command receipts and private contexts, and 512 KiB list results. Limits reject
rather than truncate or delete deduplication facts. The account gate implements
credential-revision-scoped authentication pause; the current actor reserves zero
spacing. Generic durable Retry-After feedback and autonomous scheduled polling are
not implemented by this source slice.

## Verification status

This is a source-only candidate. Tests prepare real SQLite, isolated PostgreSQL,
concurrent fence, credential ABA, original Ready pin and admitted-close contracts.
External providers prepare loopback HTTP, real UDS and synthetic DOM contracts.
No build, typecheck, test, database, HTTP operation or review was run here. Central
assembly must combine the frozen shared interfaces, identity, Scan, schema2,
Management service, Action pin/lock and product runtime jobs2-management2 format before running
those contracts. Product paid operations, live sessions, NAS and full weft-ingest acceptance
remain unverified. Earlier provider-specific freezes remain historical inputs.
