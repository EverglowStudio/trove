# P21 product metadata scale driver

This is the first P21 metadata slice, using a real `TroveHost`, its file Owner,
and `trove_core::library::Library` in the fixed `trove` namespace. It does not
register providers, listen on sockets, mount a filesystem, or publish file
availability. It is not P21 acceptance.

The worker prepared source only. No compiler, test, fixture, database, CAS,
network, generation, review, commit or push was run. The central owner must
compose the current root/P17I formats and formal dependency/lock sources before
building. The worker base's old dependency pin is not an approved runtime.

## Input and persistent identity

`seed` accepts only the original rooted-million manifest SHA-256
`0a409f6481e8f4fc4a4f067adb0f1cbf9a58fbdf51ac5dc5e504c2e9bd18ca91`.
It streams and hashes every original byte of both NDJSON files, including the
suffix outside a selected prefix. Each line is bounded to 64 KiB. The formal
sizes are 10,000, 100,000 and 1,000,000 Items from this same input; an Entry is
included only if both endpoints are in the prefix. Re-generating a smaller
corpus changes the input and is rejected.

`--smoke` uses the first 10,100 original Items so that a correctness run also
exercises document/file metadata, multiple parents and parallel Entries. It
is explicitly classified as `correctness_only`, never a fourth scale sample.
The formal 10k prefix contains only folders. Neither mode generates fixtures.

UUIDs come exclusively from real durable mutation receipts. Like P10, the
driver stores Item UUIDs in fixed-width 36-byte disk slots. Entry slots are
indexed by the original NDJSON row, with zero holes for excluded edges.
Separate little-endian 8-byte maps identify each original command number;
`commands.ndjson` retains command IDs, ranges and receipts. A disk incoming
count map discovers roots from actual edges rather than inferring topology.
All sidecars are synced and hashed. The evidence directory is outside the
product root. Existing paths are never overwritten or automatically repaired.

File descriptors use the exact P10 deterministic BLAKE3 recipe and declared
size, with each 8192-byte block restarting the content-group sequence. This
hashing cost is timed separately. No bytes are imported into CAS and no file
is marked Ready. `content_group` is not an observed deduplication ratio.
Document creation initializes an independent empty body; the input's 4096-byte
text recipe is not materialized in this slice. Actual body text reads/edits
and CAS ingest counts remain zero. Raw audit checks every document header,
including initialization, selection, head and body identity, without loading
text. These distinctions are present in every report.

## Three independent processes

Each executable invocation performs exactly one phase. The optional Python
runner is a workspace artifact, not a Trove product dependency.

1. `seed` requires a nonexistent library root and a new evidence directory.
   It calls `TroveHost::initialize`, then typed `Library::apply` batches under
   the normal 1024-mutation budget. It checks canonical counts, receipts,
   input hashes and absence of local availability, and records the first
   actual query after a committed batch. It retains bounded page/parent
   witnesses rather than an in-memory million-node graph.
2. `probe` requires the completed seed from the same executable and compiled
   lock/source hashes. It strictly opens the same root with `TroveHost::open`.
   It verifies epoch/version/counts, roots, the first two wide-directory
   pages, 32 distributed directory selections plus special cases, and paged
   parents against original UUID/name witnesses. Duplicate seed commands
   must return the persisted original receipt and mappings. Move, reorder,
   explicit same-name Entry collision and a cold Item title update preserve
   identity and retry semantics. Stale expected versions must conflict.
   Query/import/projection counters are checked on the *same Owner's Store*.
   Reorder-to-End validation traverses its target separately from mutation
   latency. This phase never calls rebuild.
3. `raw-audit` strictly opens that same root after a completed probe. It
   enumerates all mapped canonical Items and all folder Entry pages using
   bounded typed APIs. Counts plus an order-independent SHA-256 record sum
   must match the original input and exact probe edits. It reads real raw
   manifests/fragments, verifies every creation UUID/command map and complete
   BLAKE3 fragment hash, then invokes the existing `Store::item_rebuild`
   through the Owner. Full ordered projection fingerprints, body headers,
   Item/Entry counts, epoch and version must remain identical afterward.
   The full scans and raw rebuild have separate timings. This deliberately
   expensive maintenance audit is not a reopen or query performance result.

All phase results are published only after two real `host.close()` calls.
Operation, first-close, repeated-close and evidence errors retain their order;
cleanup is awaited even after an operation fails. SIGINT/SIGTERM are observed
at driver boundaries without dropping a submitted product operation. Raw
rebuild is awaited once started. There is no performance timeout or forced
kill. Failure retains partial data, claim files and evidence for diagnosis;
there is no automatic resume path.

## Measurement boundaries

The original P03/P10 limits are checked against compiled public constants:
4096 allocated records per shard, 8 documents / 64 MiB encoded cache,
8 candidate documents / 64 MiB assembly, 8 MiB fragment/checkpoint,
1024 mutations, 128 page/tie records, and the original transport bounds.
The host keeps ordinary INFO logging and the CLI's 64 GiB staging limit,
30-second lease and one-hour ingest call timeout. No ingest calls are made;
these are configuration limits, not preallocated bytes or measurement
deadlines. The driver does not adjust caches, queues or product limits.

Reports separate stream/descriptor/apply/query/mutation/audit/close timings.
The external runner records each child process's wait4 CPU and peak RSS.
These are neither simultaneous process-tree RSS nor SQL/mmap/OS cache metrics.
A new process is not proof of an OS-cold cache. The runner never evicts OS
caches. It records individual samples and does not invent tail percentiles.

Known SQLite database/WAL/SHM files are stat'ed after close; CAS is not walked.
Raw audit reports actual organization fragment payload bytes and serialized
manifest JSON bytes. Physical per-table/index/checkpoint/body-history bytes,
SQL execution plans, scanned rows and loaded row bytes have no public meter
in the inspected API, so they remain explicit gaps. Cache imports, encoded
bytes and projection counts do not stand in for those missing measurements.

Sidecar/source hashes are checked before host-open timing. Their CPU/I/O is
included in external phase wall/CPU/RSS measurements. Full corpus hashing is
inside seed streaming time. Serialized reports and assertion work are outside
individual typed query timings. Formal sampling must run without concurrent
builds or unrelated measurements.

## Central build and invocation

The package needs `trove-core` as a Unix dev dependency. `serde` with `derive`
and `sha2 = "=0.10.9"` must also be available; the inspected central candidate
already declares both as Unix dependencies. Existing `blake3`, `uuid`, Tokio,
Clap and JSON dependencies are reused. Cargo auto-discovers this example.
No production/root manifest or lockfile is changed by the worker.

After central source composition and locking, with the existing shared target:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 \
CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target \
cargo test --locked --offline -p trove-host --example p21_library_scale -- --test-threads=1

CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 \
CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target \
cargo build --locked --offline --release -p trove-host \
  --example p21_library_scale --message-format=json
```

Run these only in the central Trove checkout, never this source worktree.
Keep Cargo's actual executable field and the complete source closure, features,
toolchain, lock and binary hashes. The main process embeds driver source,
workspace/package manifest and lock hashes; that does not identify arbitrary
Cargo dependency path overrides by itself.

Given the exact built executable in `P21_BIN`, an existing canonical parent
`P21_SAMPLE`, and the original fixture directory in `P21_FIXTURES`:

```sh
"$P21_BIN" --library-root "$P21_SAMPLE/library" \
  --evidence-root "$P21_SAMPLE/evidence" seed --fixtures "$P21_FIXTURES" --smoke
"$P21_BIN" --library-root "$P21_SAMPLE/library" \
  --evidence-root "$P21_SAMPLE/evidence" probe
"$P21_BIN" --library-root "$P21_SAMPLE/library" \
  --evidence-root "$P21_SAMPLE/evidence" raw-audit
```

Use a new sample parent for each formal `--limit 10000`, `--limit 100000` and
`--limit 1000000` seed. Keep processes serial. Absolute paths must have existing
canonical parents (for example `/private/tmp`, not the macOS `/tmp` symlink).
The workspace handoff includes the serial Python runner and exact central
record-build/sampling commands. The small direct contracts exercise actual
host/receipt/graph/body-header/reopen/rebuild behavior plus streaming and disk
mapping failure paths; they are not million-scale evidence.

The remaining P21 worksets still require production P11 initial sync, selected
real bodies and offline backlog; P17I/provider/P12/NAS/CAS; actual mounted long
video; concurrent mixed load; full process/logging lifecycle observations;
missing SQL evidence; central validation and the single P21 review. M12 UI and
Route remain owned by the central path. M13/M14 retain their independent media
acceptance, and P21 does not wait backward on M15.
