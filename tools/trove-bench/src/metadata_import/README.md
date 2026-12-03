# Content metadata import

`metadata_import` imports allowlisted content metadata from a read-only file-store SQLite snapshot. Import, audit and reopen operate on metadata. A separate `mark-ready` operation verifies adopted CAS bytes in an existing candidate.

```sh
cargo run --locked --release --manifest-path tools/trove-bench/Cargo.toml --bin metadata_import -- \
  inspect --source /path/to/source.sqlite3
cargo run --locked --release --manifest-path tools/trove-bench/Cargo.toml --bin metadata_import -- \
  import --source /path/to/source.sqlite3 --data-root /path/to/new-library --page-size 128 --batch-size 1024
cargo run --locked --release --manifest-path tools/trove-bench/Cargo.toml --bin metadata_import -- \
  audit --source /path/to/source.sqlite3 --data-root /path/to/new-library
cargo run --locked --release --manifest-path tools/trove-bench/Cargo.toml --bin metadata_import -- \
  reopen --source /path/to/source.sqlite3 --data-root /path/to/new-library
```

Reusing the same frozen source and data root resumes the persisted journal with its original commands, payloads and expected versions. Source reads remain bounded to `--page-size 1..128`; commands aggregate across pages within one table, targeting `--batch-size 1024` (default), with `1..1024` accepted. Actual command JSON remains bounded to 4 MiB and the platform keeps its existing mutation, shard and assembly limits. Tables, entity/relation phases and canonical-reference dependencies flush in order. A prepared command is never split or assigned a new ID after an unknown result. A retry after completion creates no new Items or Edges. Cancellation joins accepted operations and closes the Store, source transaction, journal and lock; the JSON receipt reports operation and cleanup outcomes separately. `--limit` selects a prefix of each source table for limited checks. Such prefixes can omit relation endpoints; they are not a complete import or a representative sample.

## Merge into an existing candidate PostgreSQL workspace

Pass `--candidate-postgres /absolute/candidate.json` to `import`, `audit` and `reopen`. Keep the same frozen SQLite file at the inspected path and use the same `--data-root` for its private SQLite journal. The PostgreSQL Owner and Trove workspace must already exist. The tool opens the current storage format with `Owner::open_existing`.

The descriptor and the PostgreSQL URL file must be absolute, owner-only regular files. The URL file holds a single PostgreSQL connection URL. Fill the descriptor with the persistent Owner ID, workspace, and source ID and evidence from the `inspect` receipt. The following structure shows the source's native composite keys and the candidate's public identity and publication fields.

```json
{
  "database_url_file": "/private/fixture/pg-url",
  "owner_id": "<candidate Owner ID>",
  "workspace_id": "<candidate workspace>",
  "source_id": "<inspect.result.source_id>",
  "source_evidence": "<inspect.result.source_evidence>",
  "bindings": [
    {
      "table": "actor_accounts", "key": [1], "item_id": "<existing author UUID>",
      "source_provider": "fixture", "external_id": {"namespace": "fixture:public", "value": "author/1"}
    },
    {
      "table": "blobs", "key": ["<64-digit source hash>"], "item_id": "<published File UUID>",
      "publication": {"namespace": "<job namespace>", "publication_scope": "<scope>", "target_key": "<target key>"}
    }
  ]
}
```

Supply verified overlaps. `resources` accepts the same public evidence as `actor_accounts`. Each public pair requires its exact source provider. A File accepts its current publication reference, its projected public pair and provider, or both. The tool verifies every supplied identity, the File UUID, the source hash and byte length. An unbound overlapping hash or ambiguous result fails preflight. Rows outside the crosswalk keep the ordinary source-scoped mapping. A matched Item retains its original title, external ID, properties and File revision. It gains missing derived facts, source types and the full legacy row. Edges use the original UUIDs and carry independent source assertions.

One native command receipt binds the journal to the Owner, workspace incarnation, frozen source and crosswalk. The audit reports the post-schema baseline and the number of source entities bound to existing Items. It compares the Ready File count at entry and exit for each invocation, so files verified by a separate byte-adoption pass can be audited after reopening. The candidate is isolated for the merge. Commands check the observed Item version. Recovery replays each prepared command with its original arguments. A definitive native stale-version rejection retires that unapplied plan and leaves its source row eligible for replanning.

After adoption, pass the successful `cas_adopt` output and the same source, journal and candidate to the local verifier.

```sh
metadata_import mark-ready --source /frozen/source.sqlite --data-root /candidate/journal \
  --candidate-postgres /candidate/candidate.json --cas-root /candidate/cas \
  --receipts /candidate/adopted.jsonl
```

Use `--receipts -` to stream the JSONL through standard input. Each newline-terminated JSON object contains `outcome` (`linked` or `reused`), `hash` and `size`. The tool processes one line at a time and resolves the File UUID from the original journal's `entity/blobs` receipt. It verifies the chunks and complete BLAKE3 and holds the CAS in use until the conditional local write commits. The summary reports the last attempted line, changed and already-ready counts, and the last committed File state. A failure stops at that line. Retrying the input verifies earlier bytes again and preserves the current selection and source.

## One source record per row

The v12 mapping uses Weft Item storage schema 17 and organization schema 5. It keeps the complete allowlisted source row, source key and fingerprint once: on the existing entity Item, or on the primary existing assertion Edge for a relation-only row. It adds no source-record Items or domain tables. Derived Edges retain their endpoints, relation, assertion identity, roles and confirmation properties, with an explicit `file-store:source_record` address to the anchor. Each tagging produces one primary tagged Edge. Its canonical `trove:tag_scope_ref` and `trove:provider_tag_ref` properties replace the independent tag-scope and tag-provider edges; provider-tag Items, explicit mapping assertions and concept hierarchy remain independent business facts.

An Item anchor uses its UUID. An Edge anchor uses the exact parent, child, relation and stable assertion. `source_records::resolve` reads the anchor through Library, checks uniqueness and liveness, and validates the source key and fingerprint. Resolution does not require the original source database or local import journal. Missing, ambiguous, cyclic or inconsistent anchors return an error.

Anchor lookup and relationship audits use the canonical shared `ItemQuery { scope, predicate, order }`. `Children`/`Parents` keep `order: []`, with `ScopeEdge` matching the source assertion on the selected Edge; they never combine evidence from separate parallel assertions.

Only explicitly indexed properties support value filters. The importer installs the `file-store:assertion` definition used for anchor lookup; the catalog installs the existing identity/source/role properties and the narrow fact properties in `catalog::facts`. `trove:date_facts`, `trove:presentation_facts`, `file-store:row`, `file-store:fingerprint`, `file-store:source_record` and other unqueried source fields keep their full values without a value index. Querying these unindexed fields returns an explicit error; it does not follow a source-record address or scan source JSON. Resolve the anchor explicitly to read the full source fields. Create each fresh import in an independent empty destination. Opening an existing destination and replaying a pending command require its current v12 format. Schema counts come from actual initialization receipts, including the assertion definition.

For source trees, the importer projects `artifact_sources.rel_path` unchanged to Source-owned `trove:source_rel_path` (String/One/value index). The same Source mutation writes `trove:source_dir_components` as indexed String/Many: split the original path on literal `/`, exclude the final file component, and deduplicate only byte-identical directory components. Values are neither normalized nor expanded into prefixes. Single-component file paths produce an empty array. Full source record, scalar path, presentation and component array all count toward the existing 16 KiB compact-JSON owner budget; excess fails explicitly before pending payload creation, without truncation. One bounded join per `view_edge_sources` page proves the exact entry edge, Artifact, source View ID/name and full relative path against `view_paths`. Only that proof creates `file-store:source_path` from the independent Source Item to the existing Path Item. The new Edge references the primary `entry_source` source record; it does not copy the row. Missing proofs increment `source_path_unproven`; ambiguous proofs fail. Expected edge counts and audits use the actual mapping, without a fixed historical total. Namespace identity is the canonical source View UUID, including each actual historical View; equal paths or shared CAS never merge Source rows. File liveness remains a query-time graph requirement.

All view nodes retain their source type and provenance. Intrinsic directory kinds and nodes with a child entry in the same source view also receive `weft:directory` and `trove:folder`. The frozen source supplies this role through its view/parent index, including when the import selects a limited prefix.

## Source facts

Frozen date membership is proven by the source date view's logical path, Artifact, exact preferred binding, role, and Blob hash. A logical path can qualify without a materialized output registration. For each other frozen binding, the importer stores `trove:date:historical_excluded` on its assertion. The date preset reads this presence index for both directory admission and leaf selection. Catalog queries and other views continue to use their own policies. Live publications have independent member identities and can share the imported File.

The shared `catalog::normalize` functions preserve raw time inputs, exact source fields, precision and offset evidence. Known instants project only to `trove:time:<field>_ms` as signed integer UTC milliseconds. Civil dates project only to `trove:date:<field>_day` as signed proleptic Gregorian calendar days from 1970-01-01 (zero), without a timezone or invented midnight. Both families use the existing Integer property index. Unzoned timestamps remain local components unless the caller supplies an explicit, evidenced fixed source offset; local and unknown facts have neither comparable key. No current time or host timezone is consulted. Named timezone resolution requires a caller with pinned timezone data; it is not guessed here. Integer milliseconds and nanoseconds never pass through floating point.

`resources.published_at`, `remote_created_at` and `remote_updated_at` are separate content dates. `updated_at` is record maintenance. `taggings.observed_at` belongs to that tagging. `artifact_blobs.imported_at` is only `binding_imported`: the old upsert overwrites it, so it cannot prove first/latest import. The pure import-event API accepts explicit real import events and makes repeated identical events idempotent. The frozen metadata importer does not manufacture such events during migration, retry, audit or rebuild.

On `artifacts` and `view_nodes`, the importer additionally selects exactly four scalar pointers from `metadata_json`: `/local_import/first_imported_at`, `/local_import/last_imported_at`, `/local_import/filesystem/source_created_time_ns` and `/local_import/filesystem/source_modified_time_ns`. SQLite JSON-text extraction preserves exact integers and absent versus explicit null. The original scalar-column allowlist is unchanged; a `metadata_json_pointers` map contains only selected scalar values in the single source-row anchor and fingerprint. Whole metadata packages, unlisted siblings and external download timestamps are not imported. Non-scalar or incompatible pointer values return a source-value error; absent/null values produce unknown dates without fallback.

Artifacts also select five narrowly evidenced presentation pointers: `/external_media/provider`, `/external_media/identity/provider_item_id`, `/external_media/identity/provider_file_id`, `/external_media/media/index` and `/external_media/media/local_filename`. They are covered by the same source-row fingerprint. A positive provider page identity, or a checked zero-based image index plus one, supplies display page numbers; raw `ordinal` remains unchanged in the source record. Missing page evidence stays unknown. Provider-prefixed `:file:` and `:ugoira:archive` identities refine primary bindings to attachment/ugoira; explicit cover/preview/sidecar roles are never promoted. Unverified page_ordinal, asset_kind, representation and source_rel_path metadata pointers are not adopted.

Work and binding source providers come from the actual Resource; the Artifact keeps its own external provider and all selected raw and normalized facts. If that external provider is present and differs from the Resource provider, the binding retains its real Work/Artifact/variant references, original binding role, generic original filename and raw kind, and actual variant-then-Artifact MIME observations. It does not copy external work/file IDs (including a variant file-ID override), external page numbers, external local filenames or provider-specific role refinements across that ownership boundary. Generic role normalization still applies, including explicit cover, preview, sidecar, attachment and ugoira roles. Equal or absent Artifact providers retain their existing projection. A local Resource with a remote-provider Artifact is an evidenced source-writer combination; accepting the real foreign keys does not assert a supported writer for every remote-provider pairing. Artifact/variant facts are not rewritten, and shared Blob bytes never merge Work display units.

The saved first/last pointers project to `first_import`/`latest_import`. First means the source's retained first observation, including its historical writer fallback; it does not prove an earlier unrecorded history. Last is the saved real local-import upsert observation. Their provenance names the exact source row and JSON pointer; no event ID is invented. Filesystem nanoseconds remain raw and project with signed integer floor division to milliseconds. Artifact dates stay on the Artifact source Item, reached from its Work through `file-store:artifact`; view-node dates stay on their own source Item and explicit target relation. They are not copied to a Work, shared Blob, binding or another source. Binding `display_unit_ref` still resolves that Artifact's actual Work.

Binding facts resolve Artifact, Work and optional variant in bounded page reads, then resolve their canonical UUIDs in the existing journal batch. A variant belonging to another Artifact is rejected. MIME comes from the actual variant then Artifact, not the Blob's generic storage MIME. Binding identity, display unit, explicit page ordinal, raw role and normalized role remain separate. The allowlist has no binding-to-artifact_source key, so a binding never borrows one of several source paths or dates.

The adopted pointers were observed in a deterministic frozen-source prefix of 4096 rows per table, not a random sample or full-table census. Missing pointers remain unknown. Resource external-import timestamps and unverified collection or provider-specific facts remain outside this selection. Source-level normalization and bounded existence evidence are not full-import, backfill, provider-view, mounted-path or performance acceptance.

## Frozen input and recovery

A checkpoint binds the source identity, actual SHA-256 evidence of the database and any WAL, mapping version, Library space and table-prefix limit. The importer hashes the actual files through bounded reads and checks their current open-file identities and metadata while the read transaction remains open. Device/inode values are only same-open checks, not persistent identities. A changed source never replaces the saved baseline. Source hashing is part of import process time.

Startup first replays every original v12 pending command, even if the requested page size, batch target or limit changed. Only then does it validate the new source and scope. A mismatched source keeps the original pending payload as a barrier after preserving its canonical result. New plans cannot pass that barrier.

Watermarks contain the complete stable source key, phase/table and cumulative completed-row counts. For edges, a window groups eight command targets or 8 MiB of properties, checking the bound after each complete row. It preserves each parent’s append order and keeps sampled source anchors first. Its watermark advances only with the last durable command after every slot in the window finishes. Earlier batches leave immutable receipt mappings for replay. For entities, receipt mappings, command retirement and the watermark commit in one journal transaction. A partially finished row is reread and its earlier slots reuse their receipts. A table whose mapping has no output in a phase uses the inspected selection count and exact final stable key. Fully reused prefixes also commit progress explicitly. Limited scopes have independent watermarks, so skipped endpoints never advance a full import. Receipts report resumed rows and entities/edges separately from this invocation's creates and reuse checks.

An unfinished import seeks from its watermarks and rechecks the original bounded audit sample. A completed retry, `audit` and `reopen` verify every selected source row and receipt in its output-producing phases, together with the existing full-count and bounded content/relationship audits. Watermarks do not replace those checks. Cancellation discards unprepared work and drains each accepted prepare/apply/finish sequence.

## Apply diagnostics

`--apply-timing` enables fixed-category counts, total duration and maximum duration in the receipt. The host installs its subscriber before opening Owner so the actor's work is included. It retains no per-event samples, SQL text, object IDs or source values. Counts include attempted calls and are not commit acknowledgements. Durations include async waits and nested phases overlap; they must not be added as exclusive shares. Run diagnostics separately from measurements with timing disabled.

The receipt records wall time in seconds for the operation, closing Owner and total cleanup under `result.metrics`. Cleanup includes Owner. When no Owner was opened its close duration is zero. Apply failures expose a fixed Item error category or Connect status code.

The initial import stores `file-store:row`, `file-store:source_record`, `trove:date_facts`, and `trove:presentation_facts` as whole-value registers. The journal persists that choice with each command. JSON projection, indexing, and the source audit use the original values.
