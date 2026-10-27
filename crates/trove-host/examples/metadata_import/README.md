# Content metadata import

`metadata_import` is a Unix validation example for importing the allowlisted content metadata from a file-store SQLite database into an independent Trove Library. It opens a consistent read-only source transaction and does not read CAS bytes, credentials or provider state. Imported File Items are not marked locally ready.

```sh
cargo run --locked --release -p trove-host --example metadata_import -- \
  inspect --source /path/to/source.sqlite3
cargo run --locked --release -p trove-host --example metadata_import -- \
  import --source /path/to/source.sqlite3 --data-root /path/to/new-library --page-size 128
cargo run --locked --release -p trove-host --example metadata_import -- \
  audit --source /path/to/source.sqlite3 --data-root /path/to/new-library
cargo run --locked --release -p trove-host --example metadata_import -- \
  reopen --source /path/to/source.sqlite3 --data-root /path/to/new-library
```

Reusing the same source and data root resumes the persisted journal with its original commands and payloads. A retry after completion creates no new Items or Edges. Cancellation joins accepted operations and closes the Store, source transaction, journal and lock; the JSON receipt reports operation and cleanup outcomes separately. `--limit` selects a prefix of each source table for limited checks. Such prefixes can omit relation endpoints; they are not a complete import or a representative sample.

## One source record per row

The v3 import layout keeps the complete allowlisted source row, source key and fingerprint once: on the existing entity Item, or on the primary existing assertion Edge for a relation-only row. It adds no source-record Items or domain tables. Derived Edges retain their endpoints, relation, assertion identity, roles and confirmation properties, with an explicit `file-store:source_record` address to the anchor.

An Item anchor uses its UUID. An Edge anchor uses the exact parent, child, relation and stable assertion. `source_records::resolve` reads the anchor through Library, checks uniqueness and liveness, and validates the source key and fingerprint. Resolution does not require the original source database or local import journal. Missing, ambiguous, cyclic or inconsistent anchors return an error.

Ordinary property filters apply to the queried owner's own properties. Filtering a derived Edge by `file-store:row` does not follow its source-record address. Resolve the anchor explicitly to read the full source fields. Per-assertion role, source, confirmation and direction remain directly queryable. Existing v2 destinations are rejected; use a new destination for v3.

## Apply diagnostics

`--apply-timing` enables fixed-category counts, total duration and maximum duration in the receipt. The host installs its subscriber before opening Owner so the actor's work is included. It retains no per-event samples, SQL text, object IDs or source values. Counts include attempted calls and are not commit acknowledgements. Durations include async waits and nested phases overlap; they must not be added as exclusive shares. Run diagnostics separately from measurements with timing disabled.
