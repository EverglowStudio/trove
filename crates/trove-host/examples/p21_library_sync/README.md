# Production pairing on the original million-item library

This independent native example is the finite metadata synchronization successor to the completed
metadata sample. It uses `TroveHost`, `Library` and the production `item_pair`
loop. It does not seed a replacement source, copy the database, rebuild a
projection or manually call Page/Receive/Import to synchronize it. The old
`p21_library_scale` sources and reports retain their original meaning.

The source preparation was based on Trove `42284fece951fb7277a4c1584aabe62e04f43a94`
and the existing public API documented by `p21-p11-driver-shape-01/facts.md`.
It has not been compiled or executed in the worker. The central queue owns
dependency wiring, resolution, builds, the five direct contracts and the real
million-library run. No scale validation review or phase acceptance is implied.

## Input and execution identity

The source role only calls `TroveHost::open`. Runtime guards consume the exact
three original seed/probe/raw-audit reports, their saved executable/lock identity,
six sidecars and the original rooted-million manifest/NDJSON hashes. The source
root must equal the root recorded in that seed report. Its space is
`trove/p21-rooted-million`, epoch `40163ba4-1559-41fc-b446-857af03003c4`, writer
`5613729285382879205`, head/change-head/applied writer prefix **1999**, pending
zero, 1,000,000 Items and 1,042,143 Entries. The post-probe cold Item and
move/order/name-collision witnesses and the full original projection must still
match. Seed frontier 1995 is not an acceptable starting point.

Pair's actual returned ID and endpoint must match the request; live WatchPeer
results must retain that ID. WatchPeer observes an in-memory session. Startup
restores enabled pairings only, so a disabled reopen checks the exact persisted
pairing through the same Host Owner, including namespace, ID, endpoint, route
and `enabled=false`. A missing record remains an error. It does not re-save the
pairing merely to manufacture a Disabled session; enabled reopens still require
the actual restored peer, and disable within a live process still checks its
actual Disabled status after the owned session close.

An independent runner in the source artifact binds a new actual Cargo example
artifact to central metadata and equal source-before/source-after records. The
driver embeds hashes of its nine production files, workspace/host manifests and
lock; every child reports those hashes and its actual executable hash. The runner
compares all of them to the new build record. Historical data provenance is a
separate field, never a substituted identity for this executable. The runner only
hashes the lock file; it does not resolve, parse or update it, or invoke Cargo.

The runner creates one fresh output directory with sibling `target/` and
`evidence/` directories. Only `target-initial` calls `initialize`, after verifying
that target is absent. All three successor target processes use strict `open`
with the same run/root/epoch/peer/transport binding. A fresh control claim and
atomic create-new reports prevent overwriting a previous attempt. A partial run
is retained for diagnosis; there is no automatic reset, repair, replay or reseed
mode. In particular, source body preparation changes the original source once.

## Finite scenario

1. Strict-open the original source, validate saved provenance and runtime
   identity, and explicitly time a complete read-only projection check. Prepare
   real 4096-byte text for document ordinals 10000, 10010 and 10020 using the
   original `text_seed`, `input_id`, and UTF-8 recipe in `product_fixtures.py`.
   Every edit and exact idempotent retry has a durable/applied receipt. Local
   source edits mark a body selected, so source preparation explicitly clears
   that selection without discarding its bytes. The source has no outbound pair.
2. Initialize the fresh target and create its one persistent production pair
   against the authenticated source HTTP service. A forwarding boundary allows
   one real Fragment read, then severs later Fragment calls. Record actual
   pending/missing-fragment state and a real root page. Unselected organization
   synchronization must have body header activity and **zero payload RPCs**.
   Close and exit this target process before releasing the gate.
3. Strict-open that same target in a new process. Its saved enabled pair restores
   automatically; the driver makes no new Pair call. Record the first observed
   root page and frontier convergence, then separately check the complete million
   Item/Entry identity, directory order and descriptor totals against the source.
   This forwarding boundary also withholds exactly one fully consumed real
   ReceiveManifest response. The source's final command requires that fault to
   have occurred. These are real server/SQL effects, not fabricated receipts.
4. The target direct Client selects exactly the first two prepared bodies. They
   must become Ready with pending zero, exact applied version, full text and SHA;
   the third stays never selected, not Ready, head zero, version empty and text
   absent. The persistent selection page must contain exactly those two IDs.
   This proves a finite **2 selected + 1 never-selected** subset, not 99,000 bodies.
5. Disable the original pair and await its owned close. Record the target's local
   epoch/change cursor, witnesses and body proofs. On the same source execute two
   bodies × 33 edits with exact retries, one two-Item title command whose committed
   manifest actually crosses shards, a move of the original Entry and an End
   reorder. Persist the finite receipts and per-apply/retry times; separately time
   the final directory-order read. The disabled target must remain unchanged.
   Time the source's full changed projection in another explicit command.
6. Exit the target; strict-open the same root in a new process. Require persisted
   Disabled state, selection, old bodies, local epoch/cursor and witnesses before
   enabling the same pair. The production loops perform all catchup. Compare the
   new frontier and two bodies; separately scan the full million projection.
   Read the target's real applied journal from its saved local cursor and match
   the three exact source organization receipt batch IDs in order.
7. Close and exit, then strict-open the same target once more and verify its
   settled state, witnesses, selected body bytes/versions and never-selected
   control. Close every child, its direct Client, paired Host and the source's
   owned HTTP acceptors/connections. Preserve the primary error plus all cleanup
   errors. SIGINT/SIGTERM requests cooperative stop; the runner never substitutes
   a killed or unjoined process for successful cleanup.

## Measurement and fixed bounds

The HTTP wrapper forwards request and response frames without collecting whole
responses. Nine fixed method classes hold cumulative calls, polled request and
response entity bytes, max request, inflight/peak, EOF, failed and cancelled
counts. There are no payload samples or per-Item metric labels. The proxy owns at
most 16 connection tasks; its requests retain the existing organization 6 MiB
and body 16 MiB message limits. Long-lived watch responses remain streaming.
Counts exclude HTTP headers, TCP/TLS and unpolled bytes. Transport EOF and HTTP
status are not application success or durable acknowledgments. Phase snapshots
may include still-live streams; use differences between successive snapshots.

Organization pages remain 128, fragments 256 KiB, recovery 128, and the existing
cache/candidate limits remain eight documents / 64 MiB each. The driver checks
those public constants and actual cache peaks. The production 16-manifest /
16-pending / 64-chunk / 16-dependency rounds remain in the fixed Weft source; this
example adds no public API or alternate scheduler. All reads use the same Host
Owner; typed Store queries in bounded batches of 128 avoid a second Store/cache.
The read-only fixed UUID map and page-at-a-time scans avoid a full graph in RAM.

Open, input/provenance validation, body preparation, each control operation,
directory-order verification, complete graph checks, close and repeated close
have separate time fields. Frontier polls explicitly include `item_state`'s
bounded recovery work. First-page times are first **observed** pages from the
stated phase start, not guaranteed first arrival or OS/UI visibility. A slow full
audit is not hidden in a convergence measurement. Each owned child has its own
`wait4` CPU and peak RSS; they are not summed into a fictitious simultaneous
process-tree peak. No physical history/SQL scan counts or wire retransmission
totals are inferred from logical payloads.

The operator supplies `--max-wait-seconds` as a cancellation bound. It is not a
performance pass threshold, and neither the small contracts' waits nor S18's
40-second bound applies. A run is one sample, with no cold OS cache or p95 claim.
NAS, weft-ingest/CAS ingest, video, mixed load, the other original scale validation worksets and scale validation's
single R1 remain outside this source slice.

## Central invocation

The companion artifact provides the runner, exact new-file patch and independent
Cargo wiring patches. On the clean 42284fe base the example needs a dev-visible
`trove-core`, `hyper` 1 (`http1`, `http2`, `server`) and `hyper-util` 0.1 (`tokio`,
`server-auto`). A central normal `trove-core` dependency already satisfies that
first requirement; do not add a duplicate dev entry there. Root pins and locks
belong exclusively to central assembly.

Central uses the single heavy queue, two Cargo jobs, `CARGO_INCREMENTAL=0` and
default Rust stack. The direct target is
`cargo test --locked -p trove-host --example p21_library_sync -- --test-threads=1`;
strict Clippy and a release example build follow the central source/lock capture.
The runner's `record-build` command takes actual metadata, Cargo JSON and equal
source records. Its `run` command only executes that captured binary. Exact
command and record shapes are in the artifact's `central-commands.md`.

The five direct contracts cover original-state rejection, create-new evidence
and read-only UUID mapping, the nonempty bounded UTF-8 recipe, streaming
EOF/failure/cancellation accounting, and a small real Host/HTTP pairing scenario
with gap recovery, selection, disabled reopen and owned cleanup. Their presence
is not a claim that they ran; the million-library and separate-process evidence
comes only from the central execution described above.
