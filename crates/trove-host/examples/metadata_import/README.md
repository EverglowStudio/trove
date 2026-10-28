# Content metadata import

`metadata_import` is a Unix validation example for importing the allowlisted content metadata from a file-store SQLite database into an independent Trove Library. It opens a consistent read-only source transaction and does not read CAS bytes, credentials or provider state. Imported File Items are not marked locally ready.

```sh
cargo run --locked --release -p trove-host --example metadata_import -- \
  inspect --source /path/to/source.sqlite3
cargo run --locked --release -p trove-host --example metadata_import -- \
  import --source /path/to/source.sqlite3 --data-root /path/to/new-library --page-size 128 --batch-size 512
cargo run --locked --release -p trove-host --example metadata_import -- \
  audit --source /path/to/source.sqlite3 --data-root /path/to/new-library
cargo run --locked --release -p trove-host --example metadata_import -- \
  reopen --source /path/to/source.sqlite3 --data-root /path/to/new-library
```

Reusing the same frozen source and data root resumes the persisted journal with its original commands, payloads and expected versions. Source reads remain bounded to `--page-size 1..128`; commands aggregate across pages within one table, targeting `--batch-size 512` (default), with `1..1024` accepted and `1024` available as the larger candidate. Actual command JSON remains bounded to 4 MiB and the platform keeps its existing mutation, shard and assembly limits. Tables, entity/relation phases and canonical-reference dependencies flush in order. A prepared command is never split or assigned a new ID after an unknown result. A retry after completion creates no new Items or Edges. Cancellation joins accepted operations and closes the Store, source transaction, journal and lock; the JSON receipt reports operation and cleanup outcomes separately. `--limit` selects a prefix of each source table for limited checks. Such prefixes can omit relation endpoints; they are not a complete import or a representative sample.

## One source record per row

The v4 target uses Item SQL 9 and organization schema 3. It preserves the v3 source-record layout, which keeps the complete allowlisted source row, source key and fingerprint once: on the existing entity Item, or on the primary existing assertion Edge for a relation-only row. It adds no source-record Items or domain tables. Derived Edges retain their endpoints, relation, assertion identity, roles and confirmation properties, with an explicit `file-store:source_record` address to the anchor.

An Item anchor uses its UUID. An Edge anchor uses the exact parent, child, relation and stable assertion. `source_records::resolve` reads the anchor through Library, checks uniqueness and liveness, and validates the source key and fingerprint. Resolution does not require the original source database or local import journal. Missing, ambiguous, cyclic or inconsistent anchors return an error.

Only explicitly indexed properties support value filters. The importer installs the `file-store:assertion` definition used for anchor lookup; the catalog installs `trove:external_id`, `trove:source`, `trove:confirmed` and `trove:role`. `file-store:row`, `file-store:fingerprint`, `file-store:source_record` and other unqueried source fields keep their full values without a value index. Querying these unindexed fields returns an explicit error; it does not follow a source-record address or scan source JSON. Resolve the anchor explicitly to read the full source fields. Per-assertion role, source, confirmation and direction remain directly queryable. Existing v3 and earlier destinations are rejected before touching their locks or databases; use an independent empty destination for v4. Schema counts come from actual initialization receipts, including the assertion definition.

## Frozen input and recovery

A checkpoint binds the source identity, actual SHA-256 evidence of the database and any WAL, mapping version, Library space and table-prefix limit. The importer hashes the actual files through bounded reads and checks their current open-file identities and metadata while the read transaction remains open. Device/inode values are only same-open checks, not persistent identities. A changed source never replaces the saved baseline. Source hashing is part of import process time.

Startup first replays every original pending command, even if the requested page size, batch target or limit changed. Only then does it validate the new source and scope. A mismatched source keeps the original pending payload as a barrier after preserving its canonical result. New plans cannot pass that barrier.

Watermarks contain the complete stable source key, phase/table and cumulative completed-row counts. A row advances only after all its output slots finish; receipt mappings, command retirement and the watermark commit in one journal transaction. A partially finished row is reread and its earlier slots reuse their receipts. Zero-output and fully reused prefixes commit progress explicitly. Limited scopes have independent watermarks, so skipped endpoints never advance a full import. Receipts report resumed rows and entities/edges separately from this invocation's creates and reuse checks.

An unfinished import seeks from its watermarks and rechecks the original bounded audit sample. A completed retry, `audit` and `reopen` still traverse and verify every selected source row and receipt, together with the existing full-count and bounded content/relationship audits. Watermarks do not replace those checks. Cancellation discards unprepared work and drains each accepted prepare/apply/finish sequence.

## Apply diagnostics

`--apply-timing` enables fixed-category counts, total duration and maximum duration in the receipt. The host installs its subscriber before opening Owner so the actor's work is included. It retains no per-event samples, SQL text, object IDs or source values. Counts include attempted calls and are not commit acknowledgements. Durations include async waits and nested phases overlap; they must not be added as exclusive shares. Run diagnostics separately from measurements with timing disabled.
