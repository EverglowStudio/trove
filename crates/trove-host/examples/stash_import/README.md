# Stash snapshot import and query probe

This example reads an **offline Stash schema45 SQLite snapshot**, imports catalog
metadata through the normal `Library` commands, and measures same-instance Rust
query calls. It does not alter production storage, introduce business tables, or
replace Stash's own query implementation for the comparison baseline.

The schema contract is based on [Stash v0.20.2](https://github.com/stashapp/stash/tree/e685f80e3dd2575e7458302dbe63693aca7acfb9).
Use a consistent SQLite backup, close its writer, and ensure it has no adjacent
`-wal`, `-shm`, or `-journal`. The importer opens it with `mode=ro&immutable=1`,
holds a read transaction, and rejects changed file identity, size or timestamps.
An active Stash database is not an input. The source is hashed before opening;
the target binds that exact snapshot and mapping format. A different snapshot
requires a new isolated target, with no silent migration or merge.

## Mapping and scope

- Every Scene becomes one `trove:work`, with `trove:media_kind = "video"`.
  Multiple file associations never create duplicate Works.
- Nonempty Gallery and Image ratings are also imported as Works, with
  `media_kind = "gallery"` and `"image"`. Unrated nonvideo entities are outside
  this video-focused import. Empty ratings remain absent, and raw integers
  `0..100` remain exact; `>= 60` includes the three-star boundary.
  A nonempty source rating outside `0..100` rejects inspection before the target
  opens. Values are never clamped, normalized, or silently skipped. The video
  query remains `rating >= 60 AND media_kind = "video"`; it does not add an
  upper-bound filter to hide unsupported source values.
- `stash:rating100` is an explicit Integer/One indexed property.
  `stash:files` is an Array/One nonindexed property containing every selected
  Scene's file ID, original path, size, primary flag, archive references,
  duration, format, optional full MD5, and optional OSHASH.
- Source identity is the snapshot plus entity table and numeric ID. External ID
  and `trove:source_key` retain it independently of the display title. Null
  titles use an empty display title. No author or tag import is performed.
- The complete Work property encoding is checked against the existing 16 KiB
  limit before applying the batch. Oversized data fails; it is never truncated.
  Source reads use bounded pages inside the same transaction. Import command
  pages are fixed by mapping version, independently of benchmark page size.
- Metadata import creates **no File content and no Ready claim**. File origins
  remain properties of their Work until actual bytes pass through Management
  and durable ingest.

New targets use `TroveHost::initialize`; existing targets use strict
`TroveHost::open`. Metadata, Management, ingest and CAS share that host and its
Owner. This establishes the real product layout at creation, so a later byte
import can reopen the same target. `stash-import.json` contains only the format,
snapshot hash and workspace identity. Stable commands replay the same bounded
payload and canonical identities after an unknown result or process restart.

## Metadata commands

Build through the repository's established build policy. For a standalone
checkout the Cargo target is:

```sh
cargo build --release --locked -p trove-host --example stash_import
```

All paths below are caller-provided absolute paths. `TARGET` must not already
exist on first import; its parent must exist. Source data, target databases and
CAS must remain outside Git.

```sh
target/release/examples/stash_import inspect --source "$SNAPSHOT"
target/release/examples/stash_import import --source "$SNAPSHOT" --data-root "$TARGET"
target/release/examples/stash_import audit --source "$SNAPSHOT" --data-root "$TARGET"
target/release/examples/stash_import import --source "$SNAPSHOT" --data-root "$TARGET"
target/release/examples/stash_import reopen --source "$SNAPSHOT" --data-root "$TARGET"
target/release/examples/stash_import benchmark --source "$SNAPSHOT" --data-root "$TARGET" \
  --seed 26819649 --page-size 40 --samples 1 --warmup 0
target/release/examples/stash_import benchmark --source "$SNAPSHOT" --data-root "$TARGET" \
  --seed 26819649 --page-size 40 --samples 100 --warmup 5
```

`--expect-video-members N` binds an externally established expected count when
running the benchmark. It is not a hardcoded product count. Audit compares all
selected source rows, exact ratings and complete file-origin arrays, verifies
one Work per source identity, checks schema issues and confirms an unchanged
read generation. `reopen` audits, closes the host, strictly reopens it, and audits
again. Every command returns a JSON receipt with operation and cleanup outcomes;
failure is nonzero. Diagnostics use fixed categories, never source paths,
titles, filenames, property values, or arbitrary nested errors.

## Measurement boundary

The predicate is Work AND `rating100 >= 60` AND `media_kind = "video"`, ordered
by `Shuffle(seed)`. Setup constructs an independent source-membership oracle,
walks every result page, rejects duplicates or omissions, repeats the traversal,
and checks that a cursor is rejected with a different seed. Stash's older shuffle
algorithm is different: compare the full member set and within-product seed
reproducibility, not cross-product page order.

The report separates the first page, continuation page, and deepest nonempty
page. Each has raw nanoseconds and independent measurements for:

1. `Library::catalog().works`: public Item summaries and continuation.
2. `Client::item_properties`: bounded, generation-bound rating hydration.
3. `Client::item_selection_count`: an exact count of the same Work predicate.
4. The combined page + rating hydration + count call sequence.

The combined boundary includes assembling the requested rating owners from the
returned page. Source inspection, target opening, metadata audit, source oracle,
cursor setup, validation, output encoding and cleanup are outside the samples.
Warmups are excluded from the raw sample arrays. P95 is reported only with at
least 100 successful samples; N1 is a diagnostic observation. Measurements are
Rust API calls, **not HTTP/GraphQL end-to-end or UI rendering**. Stash core
Query+Resolve and its optional UI duration/size aggregates have different
payloads; preserve those distinctions in comparisons.

`audit.source_id_rating_sha256` hashes the qualifying video source IDs in
ascending numeric order, with UTF-8 `id:rating\n` per row. This allows a direct
comparison with the independent Stash DAL oracle without exposing IDs or
ratings. Target member/order hashes describe that target's canonical Work IDs;
they are not source-ID hashes.

## Combined product list API

`Library::query_page(ItemQueryPageRequest)` and `Catalog::works_page(...)`
provide a normal product call returning the Item page, requested properties,
exact total and one read version. The request contains the existing `ItemQuery`,
cursor, page limit and property paths. `query_page_at`/`works_page_at` accept an
explicit Current or already acquired Retained read point. Catalog intersects
the entire predicate with the Work type before paging and counting. This is a
generic API; no Stash, video or rating logic exists in storage or transport.

One Owner operation resolves one `QuerySource` and admits the complete query in
one snapshot. Single-Shuffle reads can reuse at most eight complete matching
UUID sets of up to 4096 owners, keyed by space, read version and normalized
membership. Seeds use the same MD5 contract to recompute the bounded ordering.
Every request still admits indexed definitions and the read point, then reads
selected Item summaries and properties from that SQL snapshot. Larger sets use
the complete SQL count/page path; no result is truncated to the cache boundary.
The requested properties hydrate only the selected page in that same snapshot.
An empty continuation still returns the full count. The API supports All and
Reachable node scopes, and explicitly rejects Roots, Children and Parents.
Existing integer/range/multiple-witness predicates and ordering keep their
semantics. Cursors bind the full normalized query, property selection and read
point. Limits remain 128 Items, 32 selected paths and 4 MiB for the entire result.
The cache holds no Item payload, ratings, response, body or local row ID. A new
read version cannot reuse old membership, released Retained inputs still fail,
and Store close drops the bounded cache. No persistent table, index, query
session or automatic retainer is added.

The benchmark retains every original three-call field. Its separate `combined`
object reports:

- `first_new_seed`: the first full product call for the requested seed, including
  admission, matching, count and selected properties. It occurs after source
  audit but **before** any shuffle traversal, legacy setup or warmup for that seed.
- `initial_sequential`: real cursor continuations through the final nonempty
  page and one empty terminal page, each with exact total and individual elapsed
  time. These are N1 diagnostics, not a percentile sample and not a claim that
  operating-system caches were cold. Host opening and source audit stay outside.
- `random_refresh`: a distinct seed on every first-page call, using the same
  warmed membership. The query still recomputes the random order and reads the
  selected rows and ratings; 100+5 samples use the same seed schedule as Stash.
- `first`, `continuation`, `deep`: independent 100+5 steady-state samples by
  default, under `total_call`. Each measured call includes the complete new API.
  Validation, source oracle, hashing and report encoding remain outside timing.

Every result checks selected ratings and count against the source audit; all
members and within-product order are compared with the retained three-call
path. The new cursor is independently checked against a different seed.

## Actual query plans

```sh
target/release/examples/stash_import explain --source "$SNAPSHOT" --data-root "$TARGET" \
  --seed 26819649 --page-size 40 --output "$NEW_PRIVATE_PLAN_JSON"
```

This calls `Store::item_query_explain` for the same catalog Work query with an
empty cursor, then `Store::item_selection_explain` for the same exact count.
Both run through `Owner::storage` on the already open host; no additional store
or manually reconstructed SQL is used. The new artifact is mode `0600` and
contains the actual plans and complete typed requests. An existing output is
never overwritten. The current Explain APIs do not expose their generated SQL:
the artifact records `sql: null` and the reason explicitly. Stdout contains only
the artifact hash, byte count, plan row counts and fixed options, not plan text
or the output path. This diagnostic does not change benchmark timing or output.

## Verified bytes

```sh
target/release/examples/stash_import bytes --source "$SNAPSHOT" --data-root "$TARGET" \
  --file-id "$FILE_ID" --map "/data=$BACKUP_ROOT" --map "data=$BACKUP_ROOT" \
  --local-import-executable "$PROVIDER" --local-import-artifact "$ARTIFACT" \
  --max-file-bytes 67108864
```

Repeat `--file-id` to select up to 128 files per invocation. The default per-file
limit is 64 MiB; explicitly raise it for larger inputs, up to the host's 64 GiB
staging limit. Select only applicable mappings. The same command can be rerun
after a normal close/reopen. The command audits the Work metadata before and
after byte import and reports whether those facts remain identical.

The module selects explicit `file_id` values from the imported video source,
finds every existing Work for each file, and maps original paths through explicit
`SOURCE_PREFIX=ABSOLUTE_LOCAL_DIRECTORY` pairs. Absolute `/data` and relative
`data` require distinct entries. No prefix, missing file, wrong size, ambiguous
matching backups, unsupported archived files, and symlink leaves fail explicitly.
The selected local file must be a regular readable file of the exact source size.
The source can be any selected video file; it is not limited to built-in IDs.

Before ingest, the complete bytes are hashed with SHA-256 and BLAKE3. When the
source contains a full MD5, the explicit MD5 program must also match it.
The program contract is `openssl dgst -md5 -r` with bytes on stdin; the default
is `/usr/bin/openssl`. Paths and filenames are never passed through digest output.
OSHASH remains an unverified weak source fingerprint. Without source MD5, matching
size and before/after identity do not establish historical content equality;
the reported readback hashes establish equality with the selected bytes only.

The normal path is Management resolve → stable submit → local-import process →
durable ingest. Its returned mappings must identify one real File. Complete CAS
readback through `FileHost::read_item` must match both hashes before
`Catalog::link(trove:file)` binds it to every existing Work. The link API checks
File content. Ingest-published File properties are preserved. Retrying the same
snapshot, selection, mapping, provider artifact and byte limit reuses the existing
job and links; changing that bound intent is a conflict, not an implicit retry.
Reports contain only counts, hashes, booleans and timings. Close belongs to the
caller and always drains the shared host after the operation, including failures.

## Synthetic verification

The ordinary contracts create real SQLite snapshots and isolated product hosts.
They cover rating boundaries and absence, Gallery/Image isolation, multiple and
shared file origins, duplicate commands, close/reopen, exact 536-member/14-page
traversal, seed-bound cursors, changed snapshot refusal, schema mismatch, and the
16 KiB refusal. CLI contracts parse `--source` both before and after the
subcommand, and require a fixed runtime refusal when it is missing. Local
mapping contracts use tiny synthetic bytes, not media.

```sh
cargo test --locked -p trove-host --example stash_import -- --test-threads=1
```

The real local-import process contract is explicitly ignored unless the caller
provides the centrally built executable and its matching artifact:

```sh
WEFT_LOCAL_IMPORT_EXECUTABLE="$PROVIDER" \
WEFT_LOCAL_IMPORT_ARTIFACT="$ARTIFACT" \
cargo test --locked -p trove-host --example stash_import \
  management_cas_readback_repeat_and_reopen_preserve_work_and_file_metadata \
  -- --ignored --test-threads=1
```

This contract creates seven bytes of synthetic file content, imports through the
real provider, verifies all readback, closes/reopens the host, and repeats the
same commands. Missing provider inputs fail rather than silently skipping the
contract. It does not prove NAS coverage or full multi-terabyte transfer.
