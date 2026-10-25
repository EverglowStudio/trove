# Durable scans

This module is the provider-independent scan coordinator. Providers own source
identity interpretation, selection, remote enumeration and policy. Management
persists typed observations and enforces the transaction and publication contract.
It contains no provider-specific timestamps, HTTP status rules or task parsers.

## Public surface

`runtime/scans.rs` implements `Management::{prepare_scan, get_scan, wait_scan,
cancel_scan, commit_scan, archive_scan}`. `ManagementStore::{scans, checkpoint,
checkpoint_entries, source_objects}` supplies bounded typed queries. The existing
Management Connect service and CLI receive field-by-field protobuf projections;
`wire/common.rs` also supplies the common conversions used by external operations.

`PrepareScan` freezes the command UUID/digest, execution binding and all old head
pins. The binding contains the actual node identity, source/account revisions and
credential revision. `ScanCall` is ephemeral: its route and existing private
Action context are not stored in the scan request or returned by queries. A
provider may declare Scan without Session; no remote account identity is invented.

Preparation ends at `Prepared`. It neither submits weft-ingest jobs nor advances a head.
Only explicit `CommitScan` publishes and commits. Repeating the same command
returns its retained state/result; a different request digest conflicts.
`Interrupted` observation is never resumed from its previous cursor. A new command
starts from the still-committed heads. `Prepared`, including recovered publication,
requires explicit commit.

## Step and evidence transactions

An accepted step holds the existing Management metadata lock. Its request and
response digests, immutable page parts and record occurrences, decisions,
candidate entries and headers, continuation and pending evidence request commit
together. Accepted step replay requires both exact digests. A page seal must match
the public `PageDigest`; decisions require a sealed page. Record ordinal and page
position are distinct from the canonical source key, so duplicates are preserved.

At most one `EvidenceRequest` is pending. Its complete request must match the reply
on exactly `pending_step + 1`. Old checkpoint revision verification and its header
or keyset page read hold the same lock and transaction, including PostgreSQL
ReadCommitted. The evidence is re-read in the accepting transaction. State reads
are limited to pinned heads or this run's candidate sets; page/record reads are
limited to this run. They do not expose SQL or arbitrary object access.

State pieces validate their declared format, byte length, digest and scope.
Execution source/selection uses `binding_digest`; observations, page parts and
continuations use `run_scope`; old and candidate checkpoint material uses
`head_scope`, independent of the run and credential revision. Record evidence uses
`digest(&RecordRow)`, not the metadata digest. Page, candidate and prepared folds
are the protocol implementations, including the empty candidate fold.

`PreparedSeal` and its digest are persisted. Its record/decision fold covers every
occurrence; each listed candidate must seal its full entry set and match its
previously accepted header. Candidates may be a pinned subset or empty. Commit
CAS-checks **all** original pins. Omitted candidates preserve the old revision,
header and uninitialized state.

## weft-ingest publication

Each Publish decision first creates or references a stable source-object identity
and freezes an original `SubmitJob` in the same product transaction. The stable
scope includes workspace, provider, source, account and identity format; placement,
selection, artifact, credentials and run identity do not create new objects. weft-ingest
binds this scope to namespace/plugin/space/node on first use.

Commit queries the original `JobKey` and request digest before submit or resume.
`expected_root` comes from the persisted Decision target (id, kind, version, size).
A feed observation's `source_version` is never substituted for the detail target
version. A directory root must reach recursive weft-ingest Completed, including every
child, before its record can succeed.

Every original `TargetSnapshot` and its fixed publication receipt is retained in
product proof rows before `compact_completed`. Full original source/intent,
item/edge references, terminal counts and per-target results are checked. Pure
reuse keeps the original Unchanged receipt and does not fabricate an item command.
Only then can the metadata transaction verify complete outcomes, recheck current
configuration/credentials and all old heads, and atomically commit the selected
heads plus the scan result. weft-ingest success is not rolled back by a later product CAS
conflict. Retrying reads the original command; it never uses the latest object
ledger as a historical proof.

weft-ingest context uses `start_with_context` and the actual claimed `Attempt.invocation()`.
The route permit lives through `RunHandle::wait` and owned cleanup. Returning
context bytes does not release it. SDK and SQL work accepted by an owned worker
is joined before cancellation/close completes. A dropped waiter is only a dropped
observer. Repeated wait/cancel and product close retain the first delivered error
identity; later cleanup is retained without replacing that primary cause.

## Explicit SQL layout

| Table suffix | Query and transaction fields |
| --- | --- |
| scan_scope | Scope UUID, publication scope, workspace/provider/source/account/association, artifact, identity/state formats, selection digest, exact scope binding |
| scan_head | Scope UUID, committed revision, state-set UUID, header, originating scan |
| scan_state_set | Set UUID, scope/scan references, entry count, sealed flag, final digest, bounded protocol fold |
| scan_state_entry | Set UUID and ordinal, set/key and digest indexes, format/length/digest, immutable typed entry |
| scan | Command/digest, scope/node, state/details/revision/owner, cancel/publication flags, frozen configuration revisions, step/chain, continuation/pending request, page/part/candidate/record/outcome counts, request/binding/descriptor, prepared seal/digest, committed result |
| scan_run_head | Scan/slot, scope and old revision/set, independent candidate set/header/seal, committed revision |
| scan_step | Scan/number, request/response/previous digests |
| scan_page | Scan/page key, lane/number, part and record counts, first record, seal and bounded fold |
| scan_page_part | Scan/page/index, format/length/digest and immutable typed part |
| scan_record | Scan/ordinal, page/position, canonical object-key index, observation version/material, decision, original weft-ingest request/key/digest and durable submission marker |
| scan_outcome | Scan/ordinal, typed outcome kind, original job/target/request references, proof and digest |
| source_object | Publication scope and canonical key, source, stable item/revision, original publication reference |
| scan_target_proof | Scan/record/target, original job key and exact retained target proof/digest |

There is no scan account gate. External operations own their generic account gate.
The Management2 owner composes this module's `schema::{TABLES, create,
validate_layout}` with the common and external tables. No migration or fallback
layout exists here.

## Retention and offline maintenance

The existing limits remain 4096 full scans, 10,000 pages and 1,000,000 record
occurrences per scan. Integration rows are at most 128 and payloads at most
512 KiB, with each state piece at most 64 KiB. Evidence keyset pages may return
fewer rows to fit the full request envelope; their explicit More cursor preserves
the omitted rows. Candidate entries and page parts each share the existing record limit across the
whole scan, with explicit SQL counters.
Runtime concurrency consumes the existing host slot budget.

`archive_scan` is an explicit owned operation, not a side effect of a read. It
accepts joined Committed scans and Interrupted/Cancelled observation without an
unresolved publication. It deletes at most 128 detail rows per metadata
transaction, preserving current/referenced state sets, stable objects and the
original command digest/result. Interrupted archival remains resumable. Only its
final transaction changes Full/Archiving to Archived and releases the full-scan
quota. Failed/cancelled publication does not erase recoverable weft-ingest intent to free
capacity. Old unreachable sets are reclaimed when their last retained run is
archived; current sets remain long-lived.

The three maintenance functions are `pub(crate)` in `offline.rs` and re-exported
by `scan.rs`:

```rust
async fn check_offline(db: &impl ConnectionTrait) -> Result<()>;
async fn check_recoverable(db: &impl ConnectionTrait, node_id: &str) -> Result<()>;
async fn recover_in_transaction(tx: &DatabaseTransaction, node_id: &str) -> Result<u64>;
```

They never open a pool, create an owner, start/commit/rollback a transaction, run
DDL or contact a plugin. The single ManagementStore maintenance wrapper obtains
the actual metadata node identity through the weft-ingest precheck, takes the metadata
lock, calls scan/external recovery in that same transaction, and owns its finish.
Normal Check rejects live states. Recovery permits only the verified local node:
Observing becomes Interrupted; Publishing becomes Prepared without losing its
original weft-ingest intent, prepared seal or saved proofs. Prepared has no owner.

`offline/publication.rs` calls weft-ingest's borrowed `query_connection` and
`target_connection`. NotFound is allowed only for an unsubmitted intent with neither a saved
proof nor an outcome; a durable submission marker makes a missing job invalid. Full records must match the original request/targets;
Compacting/Compacted uses the original bounded receipt and complete saved proofs,
checking any targets still retained. No weft-ingest private SQL is duplicated.

## Contract source and validation status

`tests/scan_store/mod.rs` contains actual SQLite and isolated PostgreSQL transaction
contracts for replay, evidence, seals, candidate keysets, version separation,
credential ABA, ownership recovery, old-head locking and archival.
`tests/scan_contract.rs` plus `tests/scan_support/mod.rs` uses the original
Management UDS, SDK Action/finish path and real weft-ingest tree publication. It covers
dropped observers, close/join, route lifetime, stable objects, and the window
between durable weft-ingest completion and rejected product head CAS.

This delivery is source-only. Direct installed rustfmt and static patch/hash
checks are the available evidence; none of these contracts has been compiled or
executed here. The parent owns generated protobufs, final Management2/jobs2
composition and the serial two-job verification queue. The frozen Host currently
returns only Cleanup when both the primary RPC and finish fail; this module can
retain the exact delivered typed failure/id, but cannot reconstruct a primary
error hidden by Host. That shared dependency limitation is explicitly reported.
