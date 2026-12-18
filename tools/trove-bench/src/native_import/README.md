# `native_import`

Site-agnostic, resumable, clustered-shard-order importer and view/performance benchmark for Trove Catalog Schema v4 libraries (SQLite or PostgreSQL).

## Normalized SQLite Bundle Schema

`native_import import --bundle <PATH>` requires a **sealed** SQLite bundle with no adjacent `-wal`, `-shm`, or `-journal` sidecars, computes its SHA-256 over the exact regular file descriptor, opens it strictly read-only (`sqlite://<path>?mode=ro&immutable=1`), and verifies the file stamp remains unchanged through close. It expects the following normalized tables:

```sql
CREATE TABLE provider_specs (
    provider_id TEXT PRIMARY KEY,
    spec_json   TEXT NOT NULL
);

CREATE TABLE authors (
    id              INTEGER PRIMARY KEY,
    source_provider TEXT NOT NULL,
    external_ns     TEXT NOT NULL,
    external_val    TEXT NOT NULL,
    title           TEXT NOT NULL,
    aliases_json    TEXT,
    source_url      TEXT,
    ext_json        TEXT
);

CREATE TABLE collections (
    id              INTEGER PRIMARY KEY,
    source_provider TEXT NOT NULL,
    external_ns     TEXT NOT NULL,
    external_val    TEXT NOT NULL,
    title           TEXT NOT NULL,
    source_url      TEXT,
    ext_json        TEXT
);

CREATE TABLE tags (
    id              INTEGER PRIMARY KEY,
    source_provider TEXT NOT NULL,
    external_ns     TEXT NOT NULL,
    external_val    TEXT NOT NULL,
    title           TEXT NOT NULL,
    translated_name TEXT,
    ext_json        TEXT
);

CREATE TABLE works (
    id                    INTEGER PRIMARY KEY,
    source_provider       TEXT NOT NULL,
    primary_author_key    TEXT,
    external_ns           TEXT NOT NULL,
    external_val          TEXT NOT NULL,
    title                 TEXT NOT NULL,
    summary               TEXT,
    published_ms          INTEGER,
    published_local       TEXT,
    published_granularity TEXT,
    source_url            TEXT,
    source_host           TEXT,
    ext_json              TEXT
);

CREATE TABLE work_bodies (
    work_id      INTEGER PRIMARY KEY,
    body_text    TEXT NOT NULL,
    content_kind TEXT NOT NULL DEFAULT 'plain'
);

CREATE TABLE artifacts (
    id               INTEGER PRIMARY KEY,
    work_id          INTEGER,
    source_provider  TEXT NOT NULL,
    import_day       TEXT,
    external_ns      TEXT NOT NULL,
    external_val     TEXT NOT NULL,
    title            TEXT NOT NULL,
    original_name    TEXT,
    media_kind       TEXT NOT NULL,
    media_mime       TEXT,
    media_role       TEXT NOT NULL DEFAULT 'primary',
    page_ordinal     INTEGER,
    width            INTEGER,
    height           INTEGER,
    duration_ms      INTEGER,
    first_import_ms  INTEGER,
    latest_import_ms INTEGER,
    source_url       TEXT,
    source_host      TEXT,
    rating100        INTEGER,
    collection_name  TEXT,
    ext_json         TEXT
);

CREATE TABLE files (
    id                 INTEGER PRIMARY KEY,
    artifact_id        INTEGER NOT NULL,
    variant_key        TEXT NOT NULL DEFAULT 'original',
    is_preferred       INTEGER NOT NULL DEFAULT 1,
    media_role         TEXT NOT NULL DEFAULT 'primary',
    media_mime         TEXT,
    original_name      TEXT,
    size_bytes         INTEGER NOT NULL,
    blake3_hex         TEXT NOT NULL,
    sha256_hex         TEXT,
    source_hashes_json TEXT,
    width              INTEGER,
    height             INTEGER,
    duration_ms        INTEGER,
    ext_json           TEXT
);

CREATE TABLE source_locations (
    id              INTEGER PRIMARY KEY,
    artifact_id     INTEGER NOT NULL,
    source_provider TEXT NOT NULL,
    root_id         TEXT NOT NULL,
    parent_dir      TEXT NOT NULL,
    rel_path        TEXT NOT NULL,
    external_ns     TEXT NOT NULL,
    external_val    TEXT NOT NULL
);

CREATE TABLE edges (
    id         INTEGER PRIMARY KEY,
    relation   TEXT NOT NULL,
    from_table TEXT NOT NULL,
    from_id    INTEGER NOT NULL,
    to_table   TEXT NOT NULL,
    to_id      INTEGER NOT NULL,
    role       TEXT,
    props_json TEXT
);

-- Optional (may be absent or empty)
CREATE TABLE ingest_ledger (
    id            INTEGER PRIMARY KEY,
    provider_id   TEXT NOT NULL,
    account_scope TEXT NOT NULL,
    target_key    TEXT NOT NULL,
    version_pin   TEXT,
    blake3_hex    TEXT NOT NULL,
    size_bytes    INTEGER NOT NULL,
    external_ns   TEXT,
    external_val  TEXT
);
```

### Column Notes

- `provider_specs.spec_json`: JSON-serialized `trove_core::library::views::ProviderViewSpec`.
- `works.published_ms` / `published_local` / `published_granularity`:
  - `published_granularity = "local"` (or `"local_datetime"`) with `published_local` encodes `TimeValue::LocalDateTime` into `trove:date_facts` without timezone shift, preserving literal `HH.MM` in dynamic view names.
  - `published_granularity = "day"` (or `"date"` / `"civil_date"`) encodes `TimeValue::CivilDate` into `trove:date_facts` and indexed `trove:date:published_day`.
  - Otherwise `published_ms` encodes `TimeValue::Instant` into `trove:date_facts` and indexed `trove:time:published_ms`, or `published_local` is parsed via `trove_core::library::catalog::normalize::normalize_time`.
- `ext_json`: Optional JSON object strictly validated via the shared recursive privacy guard (`trove_core::library::catalog::facts::validate_ext`) and the 4 KiB `MAX_EXT_BYTES` budget (`trove:ext`).
- Optional identity columns:
  - `account_scope` (on entity and `source_locations` tables): canonical account isolation for private Works, Authors, Collections, Tags, Artifacts, and SourceLocations (`scoped_work_external_id` / `scoped_author_external_id` / `scoped_entity_external_id`); cross-scope endpoints fail closed.
  - `authors.canonical_external_val`: optional canonical creator ID rewriting legacy username-style keys (e.g. `creator:username:<handle>`) while preserving the handle in `trove:aliases`. Also supported via CLI `--creator-aliases <json_path>` (`{ "<provider_slug>": { "<legacy_external_val>": "<canonical_external_val>" } }`) and strict `--require-canonical-creators` mode.
  - `artifacts`: `member_class`, `single_file_target`, `local_member_uuid`, `local_target_metadata_json`, `promotion_evidence_json`. All members use authoritative `trove_core::library::catalog::identity` constructors (`Platform`, `SingleFileTarget`, and `Local` persisted UUID via `local_member_external_id` / `LocalTargetMetadata`).
  - `source_locations.is_current_occupant`: optional `0`/`1` occupant flag; at most one active occupant per canonical `(account_scope, root_id, blake3(canonical_rel_path))` coordinate is permitted (conflicting active occupants fail closed).
- `work_bodies.content_kind`: Validated against `trove_core::library::catalog::facts::ALLOWED_BODY_FORMATS` (`plain`, `markdown`, `html`, `bbcode`, `richtext`, `json`; empty defaults to `plain`).
- `files`: Strictly one `trove:file` item (`ItemContentKind::File`) per `(member_external_id, variant_key)` claimed by `FileIdentity`, linked strictly via `Work -> has_artifact -> Artifact -> representation -> File` (zero `Work -> File` relation edges).
- `edges.relation`: Normalizes `trove:authored_by` -> `trove:authored`, `trove:in_collection`, `trove:tagged`, and typed directed `trove:related_work` / `trove:related_artifact` requiring `trove:relation_kind`. Legacy `trove:related_to` edges are classified deterministically by source evidence, with unclassifiable items recorded in `ImportReport.unclassified_relations`; unknown or retired (`trove:file`) relations fail closed.
- `ingest_ledger`: Registers verified historical offline version pins into `weft-ingest` via `JobStore::register_offline_version_pins_verified` using the exact `trove-management` publication scope (`trove:<source_id>:<provider>:<workspace>:<node>`), requiring a verified CAS manifest, `LocalFileStatus::Ready`, and an alive `ItemContentKind::File`. `ImportReport` records the full funnel (`version_pin_input`, `version_pin_pinned`, `version_pin_mappable`, `version_pin_ready`, `version_pin_inserted`, `version_pin_already_present`, `version_pin_conflicts`).
- Sidecar state (`--state-db`): Bound strictly to `(bundle_sha256, transform_version, target_epoch, space_id)` (with any `--creator-aliases` digest folded into `transform_version`) and persisted only after target claims commit so resuming with a different `--batch-size` preserves byte-identical Item and Edge UUIDs. It also persists explicit two-phase completion markers in `import_meta`: `graph_committed` (recorded as soon as all graph tables, views, and search rebuild commit, before CAS backfill) and `cas_backfill_verified` + `cas_backfill_target_root` (cleared before starting any CAS backfill scan and recorded only once all existing and newly adopted objects pass full content verification with `missing_source == 0`). Both `--graph-only` and `--adopt-only` require a persistent `--state-db` (rejecting `:memory:`).

## Clustered Shard-Locality Write Order

Rows are imported in strict clustered order to maximize shard locality and minimize page scatter:

1. `authors` (`ORDER BY source_provider, external_val, id`)
2. `collections` (`ORDER BY source_provider, external_val, id`)
3. `tags` (`ORDER BY source_provider, external_val, id`)
4. `works` (`ORDER BY source_provider, COALESCE(primary_author_key, ''), external_val, id`)
5. `work_bodies` (`ORDER BY work_id`) + `trove:has_body` + `EditItemBody`
6. `artifacts` (`ORDER BY source_provider, COALESCE(import_day, ''), external_val, id`) + `trove:has_artifact`
7. `files` (`ORDER BY artifact_id, variant_key, id`) + `trove:representation`
8. `source_locations` (`ORDER BY source_provider, root_id, parent_dir, rel_path, id`) + `trove:located_at`
9. `edges` (`ORDER BY from_table, from_id, relation, to_table, to_id, id`)

## Daily Views

When `--save-views` or `--views-only` is passed, `native_import` initializes `ViewStore` and creates or replaces publishable `trove:view` items in place:

- `date-type`: `presets::date_type_with_providers(&provider_specs)`
- `native`: `presets::native_with_providers(&provider_specs)`
- `imported-file`: `Operation::LocationTree` over `presets::location_tree_spec()`
- `_objects`: `Operation::Members` (`NameToken::FileHash`) over `trove:file` / incoming `trove:representation`
- `rated`: works carrying `trove:rating100 >= 0`
- `recently-deleted`: host-managed mount directory (not a `trove:view` item; reported as managed by `trove-host`).

Each `date-type/YYYY-MM-DD/` directory uses the original import day. It lists
`other/` first, even when empty, followed by videos directly in the day directory.
Non-video files retain their grouping under `other/`.

For cold first-page timing, `bench` and `scale-gate full` automatically select the
widest nonempty files-only directory in `date-type` or `native`. Use
`--wide-flat-dir date-type/YYYY-MM-DD/other` only when that directory contains
files and no subdirectories. A day containing both videos and `other/` is mixed
and cannot serve as a flat benchmark.

## Usage

```bash
# Import bundle into SQLite with CAS adoption, Ready registration, and daily views
native_import import \
  --bundle ./normalized_bundle.sqlite3 \
  --target-sqlite ./library.sqlite \
  --cas-target-root ./cas \
  --cas-source-root ./source-cas \
  --register-ready \
  --save-views \
  --batch-size 512 \
  --checkpoint-every 25 \
  --json-report ./import-report.json

# Phase 1: Commit graph metadata, views, and search index immediately (`graph_committed=true`)
native_import import \
  --bundle ./normalized_bundle.sqlite3 \
  --target-sqlite ./library.sqlite \
  --state-db ./import-state.sqlite \
  --save-views \
  --graph-only \
  --json-report ./graph-report.json

# Phase 2: Resumable background CAS adoption, Ready registration, and version-pin registration (`cas_backfill_verified=true`)
native_import import \
  --bundle ./normalized_bundle.sqlite3 \
  --target-sqlite ./library.sqlite \
  --state-db ./import-state.sqlite \
  --cas-target-root ./cas \
  --cas-source-root ./source-cas \
  --register-ready \
  --cas-jobs 2 \
  --adopt-only \
  --json-report ./adopt-report.json

# Hot-swap publishable views only from updated provider_specs
native_import import \
  --bundle ./normalized_bundle.sqlite3 \
  --target-sqlite ./library.sqlite \
  --views-only

# Benchmark read-only views, hot lookup/getattr, cold dir listing, and search
# (acquires source via read-only SQLite Online Backup snapshot; zero writes to source DB/CAS)
native_import bench \
  --target-sqlite ./library.sqlite \
  --search-query "example" \
  --progress-file ./bench-progress.json

# Run full live-mutation benchmarks (incremental refresh, 100-item pure-metadata batch,
# rule hot-switch, continuous RSS/WAL/retiring-generation peaks)
native_import bench \
  --target-sqlite ./library.sqlite \
  --mutate-live \
  --mount-path /Volumes/Trove \
  --ext-batch-size 100 \
  --json-report ./bench-report.json \
  --progress-file ./bench-progress.json

# Fast local scale gate (deterministic skewed synthetic SQLite + ANALYZE, SQL EXPLAIN + Rust refresh decisions)
# Pass --enforce-w3-refresh to require non-local imported-file Unchanged enforcement once host/core refresh updates land
native_import scale-gate fast \
  --seed 20261207 \
  --json-report ./scale-gate-fast.json \
  --progress-file ./scale-gate-fast-progress.json

# Full real-library 5-view scale gate emitting structured §6.6 gate_verdict.json
# (pass --mount-path <DIR> to measure live FSKit stat/readdir P99, or --waive mount_hot_lookup_p99_ms=<reason> for offline snapshots)
native_import scale-gate full \
  --db ./library.sqlite \
  --output ./gate_verdict.json \
  --cas-root ./cas \
  --mount-path /Volumes/Trove \
  --progress-file ./scale-gate-full-progress.json

# Strictly read-only preflight accounting (source objects, existing manifests, bytes to generate, Ready denominator, search budget)
native_import preflight \
  --bundle ./normalized_bundle.sqlite3 \
  --cas-source-root ./source-cas \
  --cas-target-root ./target-cas \
  --json-report ./preflight.json

# Strictly read-only SQLite DB stats (main/WAL/SHM bytes, dbstat/freelist, mount generations per view, work_body counts)
native_import db-stats \
  --db ./library.sqlite \
  --json
```
