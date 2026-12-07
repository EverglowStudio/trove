# Stash snapshot import and query probe

This example reads an **offline Stash schema45 SQLite snapshot**, imports catalog
metadata through the normal `Library` commands, and measures same-instance Rust
query calls. Source snapshots remain immutable; every target mutation uses the
explicitly selected product host. No Stash business tables are introduced, and
Stash's own query implementation remains the comparison baseline.

The schema contract is based on [Stash v0.20.2](https://github.com/stashapp/stash/tree/e685f80e3dd2575e7458302dbe63693aca7acfb9).
Use a consistent SQLite backup, close its writer, and ensure it has no adjacent
`-wal`, `-shm`, or `-journal`. The importer opens it with `mode=ro&immutable=1`,
holds a read transaction, and rejects changed file identity, size or timestamps.
An active Stash database is not an input. The source is hashed before opening;
the target binds that exact snapshot and mapping format. A different snapshot requires a new explicitly bound target. The v2 marker rejects
older formats without adaptation.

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
- `stash:snapshot` is a generic String/One indexed property selecting the exact
  imported snapshot in a mixed library.
- `stash:rating100` is an explicit Integer/One indexed property.
  `stash:files` is an Array/One nonindexed property containing every selected
  Scene or rated Gallery file ID, original path, size, primary flag, archive
  references, optional video duration/format, optional full MD5, and OSHASH.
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

New targets use `TroveHost::initialize_with_job_budget`; existing targets use strict
`TroveHost::open_with_job_budget`. Metadata, Management, ingest and CAS share that host and its
Owner. This establishes the real product layout at creation, so a later byte
import can reopen the same target. `stash-import.json` v2 binds the snapshot, workspace, space epoch, host node,
canonical CAS root and explicit internal/external CAS choice. Stable commands replay the same bounded
payload and canonical identities after an unknown result or process restart.

Every importer open explicitly selects an 8192-job budget for both Management
bindings and ingest admission. The selected source set needs at most 5755 jobs:
125 archives, 5077 image-file representations and 553 videos. The 4303 Image IDs
do not replace distinct source-file identities when sizing this budget. Ordinary
hosts retain the default 4096; the validated platform ceiling is 8192. This is a
budget for retained complete jobs, not worker concurrency, staging bytes or CAS
size. Completed jobs keep counting because their immutable requests and detailed
target mappings remain available for repeat validation. The importer never calls
`compact_completed`, which retires that detail, or deletes receipts to make room.
The budget is selected on each open without changing the marker or schema;
lower-budget readers can reopen and replay existing jobs but cannot admit new
jobs above their selected limit.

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
one Work per source identity, checks schema issues on this snapshot and confirms an unchanged
read generation. Unrelated Work and preexisting schema issues remain intact;
audit reports their issue count and digest without emitting their content. `reopen` audits, closes the host, strictly reopens it, and audits
again. Every command returns a JSON receipt with operation and cleanup outcomes;
failure is nonzero. Diagnostics use fixed categories, never source paths,
titles, filenames, property values, or arbitrary nested errors.

## Explicit adoption of an existing library

Prepare a closed, current SQL13 FileHost root with its existing `library.sqlite`,
private `staging` and `logs` directories, and an explicit existing CAS directory.
The original database must remain preserved by the caller. No source path or
workspace is inferred from a title, database filename, or directory name.

```sh
target/release/examples/stash_import adopt --source "$SNAPSHOT" --data-root "$TARGET" \
  --workspace-id "$EXISTING_WORKSPACE" --cas-root "$EXISTING_CAS"
target/release/examples/stash_import import --source "$SNAPSHOT" --data-root "$TARGET"
target/release/examples/stash_import audit --source "$SNAPSHOT" --data-root "$TARGET"
```

Adoption uses `FileHost::open_with_cas`, checks the existing workspace without
creating one, persists its v2 binding, initializes absent product tables through
`ManagementStore::open`, closes normally, then calls strict
`TroveHost::open_with_job_budget` with the bound external CAS. Product schema
admission is unchanged. Old layouts and partial
product schemas are refused. An adoption retry must match every binding; only a
bound retry can encounter already initialized current product tables. A failed
initialization still closes the FileHost. An existing v1 marker is never upgraded.
Subsequent import/audit/bytes/reopen commands obtain the workspace and CAS from
the marker. Fresh `import` continues to create its own product host and local CAS.

Gallery `stash:files` records the `galleries_files` archive associations. Metadata
alone publishes no File or Ready claim. Gallery archives are not selected by the
plain video `bytes` command; use `gallery-bytes` for original ZIPs and selected
image representations.

```sh
target/release/examples/stash_import saved-view --source "$SNAPSHOT" --data-root "$TARGET"
```

This saves two ordinary SavedView Metadata Items and one ordinary directory
root, using stable commands scoped to this snapshot and workspace. The rated view selects
Works with the exact snapshot and a rating `>= 0`, preserving legitimate zero
ratings while excluding absent values. Its Work directories expand actual
`trove:has_artifact` → `trove:representation` assertions; Scene bytes and Gallery
image pages write the required representation facts on those edges. The receipt keeps `saved_view_item_id`
and `root_item_id`, adding `source_tree_view_id`. The host can publish them under
the same root as `评分筛选` and `原始文件树` respectively. This command does not
start or verify a mount; missing sources have no readable file binding.

The source-tree view uses original source/path/file relations. Stash absolute
paths live in namespace `Stash /`, with exactly one leading slash removed from
the relative path; relative declarations use `Stash relative`. The original
declaration remains in the source key. An image's declared `.zip` path segment
becomes a virtual directory containing its pages. Original ZIP CAS Files are
not page assertions or source-tree leaves. Existing file-store origins keep
their own source semantics.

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
cursor, page limit and property paths. Catalog intersects
the entire predicate with the Work type before paging and counting. This is a
generic API; no Stash, video or rating logic exists in storage or transport.

One Owner operation resolves one `QuerySource` and admits the complete query in
one snapshot. Single-Shuffle reads can reuse at most eight complete matching
UUID sets of up to 4096 owners, keyed by space, read version and normalized
membership. Seeds use the same MD5 contract to recompute the bounded ordering.
Every request still admits indexed definitions in the live snapshot, then reads
selected Item summaries and properties from that SQL snapshot. Larger sets use
the complete SQL count/page path; no result is truncated to the cache boundary.
The requested properties hydrate only the selected page in that same snapshot.
An empty continuation still returns the full count. The API supports All and
Reachable node scopes, and explicitly rejects Roots, Children and Parents.
Existing integer/range/multiple-witness predicates and ordering keep their
semantics. Cursors bind the full normalized query, property selection and read
point. Limits remain 128 Items, 32 selected paths and 4 MiB for the entire result.
The cache holds no Item payload, ratings, response, body or local row ID. A new
read version starts with new membership. Store close drops the bounded cache.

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
readback uses `FileHost::files()` → `ManagedFiles::open_reader` once per file.
One blocking worker retains that reader and its CAS use guard while checking
every chunk, the exact length, legal EOF, SHA-256 and BLAKE3. Each requested
range is at most 256 KiB; no raw CAS path or whole-file buffer is used. The
Item and matching local Ready fact are checked before and after the scan, with
the same fixed hash/size and full Item metadata fence. Both hashes must match before
tagging the CAS File with `trove:file` and linking each existing Work through a
Schema v4 Artifact (`trove:has_artifact` → `trove:representation`). Ingest-published
File properties are preserved. Retrying the same snapshot, workspace, selection, provider artifact and byte
limit reuses the existing job and links. The first import reserves UUIDv7s for the source and its commands under
snapshot, workspace and file keys. Replays and readback look up those identities. Completed jobs use their persisted
provider identity, so relocated backups still undergo complete source hashing
and CAS readback without retransmission. An unfinished provider attempt still
requires its resolved source identity; it cannot silently switch to another root.
Reports contain only counts, hashes, booleans and timings. Close belongs to the
caller and always drains the shared host after the operation, including failures.
The importer awaits the complete readback worker before this close; handed-off
`ManagedFiles` readers are caller-owned and are not joined by runtime close.

The `bytes` report and each completed file contain four nonoverlapping wall-clock
intervals in integer nanoseconds. Report-level values sum the per-file intervals:

- `source_hash_ns`: source snapshot check, blocking-worker scheduling, complete
  source hashing and source descriptor checks, including MD5 process wait only
  when the source actually declares MD5.
- `ingest_wait_ns`: source lookup/resolve, stable submit/start, provider and
  durable ingest completion (or completed-job reuse), source descriptor check,
  mapping lookup and File metadata/hash/size validation. It includes more than
  the execution handle's `wait()` call.
- `readback_ns`: Item/Ready fences, the single managed reader acquisition,
  blocking-worker scheduling and join, all chunk verification and complete
  SHA-256/BLAKE3, EOF, and the final source descriptor check.
- `link_publish_ns`: all Work links and source-tree assertions, followed by
  the unchanged-File and source-snapshot checks.

These intervals do not overlap. `bytes.elapsed_ns` additionally includes file
selection, mapping, provider registration, duplicate-submit verification and
report bookkeeping. Source/host opening, outer metadata audits and host/source
close are outside `bytes.elapsed_ns` and inside the outer receipt's `elapsed_ns`.
Shared Gallery archive publications also expose the first three file intervals;
their `link_publish_ns` is zero because original ZIPs publish no Work link.
This does not measure Gallery extraction, page-link publication or the full
Gallery operation. Timings are measurements from the current execution, not
estimates derived from a short stack sample.

Every successful new or repeated video import records its original source path.
To add these relations for files imported by an earlier executable, use:

```sh
target/release/examples/stash_import source-tree --source "$SNAPSHOT" --data-root "$TARGET" \
  --file-id "$FILE_ID"
```

This accepts up to 128 explicit IDs, verifies the existing stable completed job,
source/workspace identity, mapping and File metadata, and writes idempotent
source-tree relations. It requires no source mapping or provider and reads zero
media bytes. It does not claim to repeat the prior complete CAS readback.

## Verified Gallery pages

```sh
target/release/examples/stash_import gallery-bytes --source "$SNAPSHOT" --data-root "$TARGET" \
  --gallery-id "$GALLERY_ID" --map "/data=$BACKUP_ROOT" \
  --local-import-executable "$PROVIDER" --local-import-artifact "$ARTIFACT" \
  --max-file-bytes 1073741824
```

Repeat `--gallery-id` to select up to 128 rated Galleries. The source transaction
pages `galleries_images` → `images_files` → `files`/`image_files`, retaining every
Image/File association and its `primary` flag. `files.zip_file_id` and
`folders.zip_file_id` must agree and identify the containing `files.id`; neither
is a ZIP entry ordinal. The selected archive set includes both direct
`galleries_files` ZIPs and additional archives referenced by those image files.
The selection is bounded at 32,768 associations and never expands to every image
found in an archive. Unrated Images referenced by a rated Gallery are page
representations, not extra rated Works.

The Weft archive runtime indexes each ZIP through `LocalFileSource` →
`MediaSession` → `ArchiveSession`, using bounded `index_page` and
`read_page(...).wait()` calls. Its existing 4,096-entry archive and 8 MiB encoded
page limits remain in force. Only selected images or same-size digest candidates
are read; unrelated oversized images do not invalidate a selected smaller page.
Image extensions are jpg/jpeg/png/gif/webp/bmp/avif, excluding system files.

Exact identity is the declared archive plus the full member path obtained from
the Stash folder and basename relative to that archive's declared source path.
An exact path must also have the declared size. If the full path is absent,
only a unique same-size, full source-MD5 match inside that same explicit archive
can reconcile it. No basename, rank, case normalization, cross-archive search or
ZIP-ID/entry-index guess is used. Missing or ambiguous members are explicit
failures; the command retains its bounded partial receipt and exits nonzero.

Both original ZIPs and selected encoded image bytes pass through the actual
Management/local-import provider, complete hashing and complete CAS readback.
Original ZIPs remain unchanged at their source. Only successful image pages bind
to the Gallery via `trove:has_artifact` → `trove:representation`; storing a ZIP
never completes its Gallery.
Successful pages also record the complete Stash declaration in the source tree,
including the `.zip` directory segment. New and repeated imports both perform
these source assertions.

Each image representation assertion stores `stash:gallery_member` (v2) inside
`trove:ext`: snapshot, Gallery/Image/File IDs, primary flag, archive File ID,
logical relative archive path (`archive_rel_path`), archive CAS reference,
declared and actual member paths, logical relative declared path
(`declared_rel_path`), original ZIP entry locator, natural archive page ordinal,
Gallery page ordinal, source MD5 and exact-path/digest match method. All path
coordinates in `trove:ext` are validated as logical relative paths without host
prefixes. Both Scene and Gallery Artifacts derive canonical `trove:publication-member`
and `trove:member-file` identities through `trove_core::library::catalog::identity`
without changing ingest-published File payload properties.
Within an archive, actual full member paths use Weft's natural order. Multiple
archives use source archive File ID order. Gallery ordinals and display names
are independent of the requested batch and include every representation. Display
names remove a common top directory and use at least four ordinal digits; source
declarations remain exact. An unresolved member prevents order assertions for
that Gallery/archive group until it can be fully matched.

Stable member commands bind the snapshot, workspace, source File/archive IDs and
declared member path, never the staging root. Private staging files use atomic
publication and retain a failed attempt's exact identity for retry. Verified
files are removed from staging after their assertions succeed. Reopen/retry
reuses completed jobs and assertions, while hashing and CAS readback run again;
completed content is not retransmitted. Archive sessions and page buffers drain
on success and failure.

## Synthetic verification

The ordinary contracts create real SQLite snapshots and isolated product hosts.
They cover explicit adoption, strict product reopen, mixed existing Work and
schema issues, source/workspace/CAS bindings, failure cleanup, Gallery archive
metadata, zero and absent ratings, Gallery/Image isolation, multiple and
shared file origins, duplicate commands, close/reopen, exact 536-member/14-page
traversal, seed-bound cursors, changed snapshot refusal, schema mismatch, and the
16 KiB refusal. CLI contracts parse `--source` both before and after the
subcommand, and require a fixed runtime refusal when it is missing. Local
mapping contracts use tiny synthetic bytes. Gallery contracts use generated
one-pixel PNGs and tiny ZIPs, including extra archive references, multiple file
representations for one Image, exact versus unique-MD5 matching, primary flags,
natural order, staging retry identity and original ZIP preservation. Source-tree
contracts exercise both namespaces, source reuse and immutable File bindings.

```sh
cargo test --locked -p trove-host --example stash_import -- --test-threads=1
```

The real local-import process contracts are explicitly ignored unless the caller
provides the centrally built executable and its matching artifact:

```sh
WEFT_LOCAL_IMPORT_EXECUTABLE="$PROVIDER" \
WEFT_LOCAL_IMPORT_ARTIFACT="$ARTIFACT" \
cargo test --locked -p trove-host --example stash_import \
  -- --include-ignored --test-threads=1
```

These contracts import seven synthetic video-file bytes and generated ZIP/PNG
fixtures through the real provider, verify all readback, close/reopen the host,
and repeat stable commands. They check source-tree backfill without media reads,
ZIPs absent from Gallery page bindings, exact provenance, unique-digest
reconciliation and ambiguous-digest refusal. Missing provider inputs fail rather
than silently skipping. They do not prove NAS coverage or a complete production
transfer. Central compilation also requires the existing workspace dependencies
`weft-archive` and `weft-media` in this package's Unix dev-dependencies.
