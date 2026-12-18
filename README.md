# Trove

A file application built on the [Weft Rust platform](https://github.com/EverglowStudio/weft).

Trove implements Rust document sessions and a typed Item library in `crates/trove-core`. The library exposes folder/document/file metadata, direct parent/child queries and graph mutations. Native file imports run through Management and the shared durable ingest runtime. `crates/trove-ffi` provides shared typed media bindings. The React Web host and Tuist iPhone/iPad/Mac Catalyst host display images, video and archive pages, observe Rust state, read bounded bytes and drain resources on close.

Images support fit, zoom, pan, animation where the platform decoder supports it, and four selected-file thumbnails at a time. Archive controls expose paged, double-page, right-to-left and bounded vertical-strip reading. Web supports CBZ; native libarchive also supplies RAR/7z pages. Unsupported formats and oversized decode plans remain explicit. Selected files are not a directory page source. Safari GIF decoding is unsupported in the recorded production run.

`TroveLibrary` adds paged browsing and fixed-version reads; native hosts open provisioned stores and resolve existing NAS pairings in Rust. Validated media scenarios include NAS playback, mounted-file reads and explicit image preview/video remux through enabled host services, preserving the original. Representative account, ingest and recovery scenarios have been validated. Coverage is scoped per provider, input and host; it does not establish every account, content type or playback case.

The Apple app requires the native media bundle described in the [Weft preparation guide](https://github.com/EverglowStudio/weft/blob/main/apple/WeftMedia/tools/DEPENDENCIES.md). This source release does not distribute the bundle.

Apple video uses Weft's libmpv/ANGLE adapter over the existing Rust byte source. Its minimum H.264/High10 product loop has been validated on Catalyst and Simulator; the remaining original-container and video matrix checks are recorded in the [Apple video notes](apps/apple/VIDEO.md). Web video uses the native element or bounded MSE remux path, including tested MKV audio-track selection. The actual supported inputs, pixel, cancellation and close evidence are recorded separately for Chrome, Safari, Simulator and Catalyst; these results do not establish every format or total process/GPU memory usage.

See [the media binding contract](crates/trove-ffi/README.md), [media UI contracts and support matrix](tools/media-ui/README.md), [Apple build/runtime instructions](apps/apple/README.md), and the [video validation scope](apps/apple/VIDEO.md).

## Library SDK example

The [Electron and Web](apps/library-example/consume.mjs), [iOS](apps/library-example/Example.swift),
[Android](apps/library-example/Example.kt) and [HarmonyOS](apps/library-example/Example.ets)
examples exercise the same Rust SDK. Each creates an isolated library, checks the
current view on a second subscription, then cancels that subscription. The first
stream stays active while the example reads both pages of `Pages` (64 and 1 entries)
and switches to `Pictures`. It opens two independent handles to `Palette.png`,
draws the first into a canvas and verifies all four pixels. After closing the
preview, it verifies that Rust can still identify the PNG from the second handle's
bytes. It waits for the library to drain and its stream to end, then reopens the
same store and checks the Item, Entry and file hash.
The report includes `observerCancelled` after the surviving stream delivers both
pages. `rootsReadyMs` measures the time to a usable root listing, which can arrive
after the initial loading snapshot. `closeMs` includes stream termination.
A failed assertion exits unsuccessfully.

Use the pinned Rust toolchain, Python 3.11+ and the native build dependencies.
For Electron, put Electron 44 on PATH or set `ELECTRON` to its executable. For Web,
install Chrome and Node 24+ and run `bun install --frozen-lockfile` for Playwright.
On macOS, set `AR_wasm32_unknown_unknown` and `RANLIB_wasm32_unknown_unknown`
to LLVM's `llvm-ar` and `llvm-ranlib` for the Wasm SQLite archive.

For mobile, follow the [UniFFI simulator setup](https://github.com/EverglowStudio/uniffi-rs/blob/frain/dev/tools/mobile/README.md).
Start an ARM64 simulator or emulator and pass its identifier explicitly. For iOS,
use an Apple silicon Mac, Xcode with Swift 6, an iOS 17+ simulator and the
`aarch64-apple-ios-sim` Rust target. Set `SIMULATOR_UDID` to the chosen device's
UDID from `xcrun simctl list devices booted`. The SDK example uses ImageIO and
Core Graphics and does not require the full Apple app's video bundle. For Android
and HarmonyOS, unlock the emulator and replace the sample serial or local address.
Android requires the `aarch64-linux-android` Rust target and
`ANDROID_NDK_HOME` pointing to an installed NDK. HarmonyOS requires the
`aarch64-unknown-linux-ohos` target and `OHOS_NDK_HOME=$DEVECO_SDK_HOME/default/openharmony`.
Choose a command from the repository root.

```sh
python3 tools/library-example.py electron
python3 tools/library-example.py web
python3 tools/library-example.py ios --device "$SIMULATOR_UDID"
python3 tools/library-example.py android --device emulator-5554
python3 tools/library-example.py harmony --device 127.0.0.1:5555
```

Each command resolves the generator and host tools from the pinned Weft source.
Electron loads the generated N-API addon in an isolated preload with Node integration
disabled in the renderer. Chrome runs Wasm in a dedicated Worker. Both use fresh
profiles. iOS generates Swift bindings from the simulator static library and Android
generates Kotlin bindings from the ARM64 shared library. HarmonyOS builds a standalone
HAR and packages it in a debug HAP. Each mobile run installs a temporary app, checks
its report for a final `PASS` and uninstalls it. The iOS runner reads the report from
the app sandbox. Mobile previews use offscreen canvases. All hosts use local synthetic
data and the original PNG.

Enable `library-example` on `trove-ffi` to export
`TroveLibrary.openExample(root, create)`. Pass `true` for initial creation and
`false` after closing the library. Native callers supply an absolute, previously
absent directory under an existing private parent. Web callers supply a storage
key of 1–128 ASCII letters, digits, periods, underscores or hyphens. Rust writes
the same Item graph and PNG to SQLite and native CAS or Worker OPFS. All five
commands also enable [owned byte copies](crates/trove-ffi/README.md#resource-lifetime-and-close).

## Native management

[`trove-management`](crates/trove-management/README.md) provides typed Connect management and the `trove --socket PATH` CLI for accounts, one-time Sources, Catalog subscriptions, credentials, provider execution and durable ingest. The subscription scheduler uses provider discovery and weft-ingest publication receipts to commit its checkpoint after Catalog projection. A provider can request an [earlier incremental check](crates/trove-management/README.md#earlier-incremental-checks) with `trove_next_check_at_ms` in the terminal checkpoint. Native execution, cancellation and close are owned by Rust. Credentials use the same store's account-private data and synchronize through explicitly authorized existing pairs; each Management instance consumes its local accepted version. Browser session observation uses a persisted account/profile/tab binding and site permission. Within one previously selected profile, Management can enroll a unique enabled account from an already permitted, declaration-matching page selected from the complete tab list. When a watched page disappears or changes, it rediscovers a matching page, drains the old subscription and capture, then updates the same binding with a revision check. Ambiguous selection, disabled bindings and unconfirmed credential writes are not overridden. Saving, synchronization and website authentication remain separate states. Route configuration stays local to its configured node.

[`trove-host`](crates/trove-host/README.md) composes the same-node Weft FileHost with management and private Unix endpoints. `trove-daemon init` explicitly creates a new store; `run` strictly opens an existing one. Local import uses the real provider, durable ingest and shared CAS, and same-instance reads return bounded verified bytes. Closing the host drains management and transports before the shared Owner and file store. macOS mounting is available through explicit mount APIs. `trove-nas` serves the existing authenticated LAN file protocol for paired Library reads; ordinary `trove-daemon run` still adds no TCP player listener.

## Item library

`trove_core::library::Library::new(client, workspace_id)` uses the fixed `trove` application namespace. `apply(command_id, expected_version, mutations)` accepts Weft's typed `ItemMutation` values, including titles, JSON properties and `Link`/`Unlink`; document body text uses the independent Item body API. `get`, `children`, `parents`, `state` and `watch` delegate to the typed Client API over the existing direct, IPC or Connect transport. There is no application namespace override or second business protocol.

`children(None, after, limit)` lists directory roots. Supplying a parent lists its direct directory children; `parents` queries the reverse directory direction. These views use `weft:directory_entry`; Metadata appears in them only when it carries `weft:directory`. Other catalog relations cannot hide a directory root or appear as file parents. Cursors are opaque and scoped to the original query. These queries never recursively expand all graph paths. Adding a `Link` gives an existing Item another relation without changing its identity or deleting its previous links. Metadata synchronization alone does not imply that this node has the file bytes.

`watch()` is an owned Rust stream of `Result<ItemSpaceState, ConnectError>`. It follows the borrowed Client's lifetime. Dropping a Library does not close the Client or Owner.

Item and Edge IDs are canonical UUID strings. Content capabilities are `ItemContentKind::{Metadata, Text, Structured, File}`; business types are independent `types` on Items and Edges. `Link` requires a `relation`, `types`, Entry `name` and an `ItemOrderTarget`: `Start`, `End`, `Before { edge_id }`, or `After { edge_id }`. Use `DIRECTORY_RELATION` for file entries. The Entry name is independent of the Item title. `SetEdgeName` changes that name, `MoveEdge` changes its parent, and `ReorderEdge { edge_id, order }` changes only its position within its parent and relation. The same Item can have a different name and order under another parent. `children(Some(parent), ...)` returns the replicated order from SQL and exposes each edge's canonical uppercase hex `position`. Roots have no manual sequence, and `parents` remains an identity listing. Cursors are live keysets; restart pagination on a watch change rather than assuming a snapshot survives reordering.

## Public metadata catalog

`Library::catalog()` exposes people, public site identities, works and tags over the same Client and Item graph. Call `initialize().await` once to install its idempotent schema Items. These are ordinary Metadata with the data types `trove:person`, `trove:public_identity`, `trove:work` and `trove:tag`; there are no catalog SQL tables or separate transport. A person and a public site identity both carry `trove:author`, so an account can author works without an inferred person. Private Management accounts and credentials are outside this API.

`create(command_id, Record { type_id, title, external_id, properties })` returns the shared mutation receipt and a canonical UUID under `created_items["record"]`. `ExternalId { namespace, value }` is stored as one scalar JSON tuple to preserve the pair atomically; `lookup(type_id, external_id, after, limit)` queries that exact identity. Lookup returns a page and does not silently merge multiple matches. Stable command IDs and identical payloads make creation retries idempotent.

`link(command_id, relation, source_id, target_id, Assertion { source, confirmed, role, properties })` creates an independent assertion Edge and returns its UUID under `created_edges["assertion"]`. `trove:identity` links a person to a public identity; `trove:authored` links either author type to a work and requires a role. `trove:file` links a work to an existing File Item; `trove:tagged` links a work to a tag. `trove:tag_parent` points from child tag to parent tag, and `trove:tag_alias` from alias tag to canonical tag. Sources, confirmation and roles are Edge properties, so disagreeing sources retain their own assertions and can be edited or unlinked separately.

`works_by_author(author_id, role, after, limit)` and `works_by_tag(tag_id, after, limit)` return **unique works**, with `edge=None`. They use `All` plus an incoming `trove:authored` or outgoing `trove:tagged` relation filter. Role filtering and deduplication happen in SQL before pagination; parallel assertions never repeat a work. Author and tag UUIDs are explicit: person-to-identity links, child tags and aliases are not expanded implicitly.

`works(ItemQuery, after, limit)` accepts `scope`, `predicate` and an ordered `Vec<ItemQueryOrder>`. It intersects the entire predicate with `trove:work` before SQL pagination and accepts node scopes (`All`, `Roots` or `Reachable`). `ItemPredicate` composes `And`, `Or`, `Not`, `Filter`, `Ids`, `PropertyState`, `Scope`, `Relation` and nested `Exists`. Relation conditions use `Any`, `All` or `None` over explicit target UUIDs. Their `edge_predicate` applies to one evidence Edge; an `Exists` also applies its `target_predicate` to that Edge's actual target. Repeated targets and parallel edges do not increase the target count. `Any([])` and `Or([])` match nothing; `All([])`, `None([])` and `And([])` impose no restriction.

Use `Library::query` with `Children`/`Parents` and `order: []` to read individual source assertions, including repeated Items with different Edge IDs, properties and positions. `ItemPredicate::ScopeEdge` filters the selected assertion and is admitted only in the top-level Boolean tree of those assertion scopes. `works` rejects assertion scopes. `schema_issues(after, limit)` provides bounded repair information after concurrent merges; ordinary queries continue to show the retained facts. Delete/restore and unlink/restore-edge use the existing `Library::apply` mutations and receipts. `record_mutation` and `assertion_mutation` build the same mutations for bounded batches with temporary references, including import jobs and registered domain types/relations.

Catalog initialization registers the identity/source/role properties and narrow source, tag, media and date facts with the required value indexes. `catalog::facts` and `catalog::normalize` add typed facts through the same mutation/schema path. Tag scope/provider references belong on the same tagged Edge. Instant dates use `trove:time:<field>_ms`; civil dates use `trove:date:<field>_day` (1970-01-01=0, without timezone conversion). Unknown and unzoned dates have neither key. Raw date/presentation packages remain unindexed. Custom scalar properties need an effective `ItemPropertyDefinition.value_index=true` before value filtering or ordering; missing/disabled indexes return an error even for an empty library. `PropertyState` tests presence without a value index; explicit indexed null and a product's explicit unknown marker remain separate from missing.

`order: []` selects the scope's default order. Node queries also accept up to four ordered keys: `Title { direction }`, `Time { path, direction }` and `Shuffle { seed }`. Title uses case-sensitive UTF-8 bytes. Time uses an explicitly indexed ordered i64 property, including an explicit civil-day path; the earliest valid i64 is the representative key, and missing values remain last in either direction. Shuffle accepts the complete u64 seed and is deterministic for an unchanged result set. The final tie-breaker is Item UUID ascending. Cursors bind the complete normalized predicate, key order and seed; page size can change within `1..=128`. These are live keysets: restart after a watch change, because writes between pages can move results across an already consumed boundary.

The existing `trove` CLI exposes this API on the host's **platform socket**. Management commands use their existing management socket:

```sh
trove --socket /path/to/library/platform.sock catalog --workspace library init
printf '%s\n' '{"type_id":"trove:public_identity","title":"Public author","external_id":{"namespace":"example.org","value":"author-42"}}' | \
  trove --socket /path/to/library/platform.sock catalog --workspace library create --command-id author-42
trove --socket /path/to/library/platform.sock catalog --workspace library lookup example.org author-42
trove --socket /path/to/library/platform.sock catalog --workspace library author-works AUTHOR_UUID --role author --limit 64
trove --socket /path/to/library/platform.sock catalog --workspace library tag-works TAG_UUID --limit 64
```

`catalog link --command-id ID` reads strict JSON with `relation`, `source`, `target` and `assertion` fields from stdin. `catalog works` reads the canonical `ItemQuery` and calls the unique-work API; `catalog query` reads the same DTO for general Item or assertion queries. All three fields (`scope`, `predicate`, `order`) are required. Query and predicate records reject unknown fields; there is no legacy query conversion. Replace the three UUID placeholders below to find works by an author in the author role, with confirmed evidence and both tags, sorted by title:

```sh
cat <<'JSON' | trove --socket /path/to/library/platform.sock catalog --workspace library works --limit 64
{
  "scope": {"kind": "all"},
  "predicate": {"kind": "and", "predicates": [
    {"kind": "relation", "filter": {
      "relation": "trove:authored", "direction": "incoming",
      "targets": ["AUTHOR_UUID"], "mode": "any",
      "edge_predicate": {"kind": "filter", "filter": {"types": [], "properties": [
        {"path": ["trove:role"], "operator": "eq", "value": {"kind": "string", "value": "author"}},
        {"path": ["trove:confirmed"], "operator": "eq", "value": {"kind": "bool", "value": true}}
      ]}}
    }},
    {"kind": "relation", "filter": {
      "relation": "trove:tagged", "direction": "outgoing",
      "targets": ["TAG_A_UUID", "TAG_B_UUID"], "mode": "all",
      "edge_predicate": {"kind": "and", "predicates": []}
    }}
  ]},
  "order": [{"kind": "title", "direction": "asc"}]
}
JSON
```

Use `[]` for assertion ordering, `[{"kind":"time","path":["your:indexed_time"],"direction":"desc"}]` for an explicit time property, or `[{"kind":"shuffle","seed":18446744073709551615}]` for a seeded work order. Preserve the full integer seed when preparing JSON. A selected assertion condition has the shape `{"kind":"scope_edge","predicate":{"kind":"filter","filter":{"types":[],"properties":[]}}}` and can be combined with Item conditions using `and`. Query stdin is bounded at 4 MiB. `catalog issues` reads schema repair hints. Page commands accept `--after` and `--limit` in `1..=128`. `catalog get`, `delete`, `restore`, `unlink` and `restore-edge` use canonical IDs. Writes never infer an external retry after an unknown result; repeat the original command and payload explicitly.

The [content metadata import tool](tools/trove-bench/src/metadata_import/README.md) validates file-store imports, journal recovery and source provenance through the same Library API.

For a catalog node list that needs properties and an exact total, `Catalog::works_page` uses the same-snapshot Weft query operation. It intersects the Work predicate and returns the page, requested properties, pre-cursor total and live version together. Edge assertion scopes use their own APIs.

The [Stash snapshot tool](tools/trove-bench/src/stash_import/README.md) imports schema45 video metadata and ratings, verifies explicitly mapped files through Management and CAS, and measures seeded random video queries with pagination through the same Rust APIs.

## Native file and directory import

Local import uses `trove_management::Management` and the registered `weft.local-import` executable from the same pinned Weft source. `resolve_local_source(ResolveLocal)` inspects an explicitly selected absolute root and records its Source, workspace, entry name and optional parent Item. `submit(Submit)` durably binds a command ID, Source, provider artifact and per-file byte limit. `start(Start)` supplies fresh `{ "root": "..." }` context with anonymous authentication and the Local route choice. The same typed operations are exposed by Management's Connect API and CLI; see [Management](crates/trove-management/README.md).

The read-only provider resolves the root, enumerates bounded immediate-child pages and streams pinned file bytes. `weft-ingest` owns the durable frontier, cancellation, disk work, CAS verification and transactional Item/Ready publication. It preserves directory hierarchy and empty folders. Distinct source paths create distinct Items even when their bytes share a CAS object. Source filenames name their Entries; the explicitly selected entry name attaches the imported root to its parent. Imports never delete source files or consume sidecars.

`Execution::wait()` and `Management::wait(command_id)` join the owned execution. Dropping an Execution only detaches that observer. `Management::cancel(command_id)` durably withdraws the job and waits for provider, disk and control cleanup; previously published Items remain. `Management::close()` drains admitted work and pauses active jobs before the host closes shared services. Resumption requires an explicit start with fresh context. Job queries and mappings are durable results; live progress is observation rather than a publication receipt.

Local source versions are validated by the provider. Symlinks, nonregular entries, non-UTF-8 names and source changes cannot produce readable file versions. A directory import is a live traversal, not an atomic filesystem snapshot. Discovery and mapping pages are bounded at 128 entries; per-file and staging limits belong to the submitted job and ingest configuration. Library capacity is independent of these per-operation limits.

`Library::local(owner, workspace_id)` remains a convenience constructor for direct metadata queries and mutations. It does not start import workers or own the Owner's shutdown. Web clients consume the same typed Item metadata; local filesystem import runs on a native host.

## Document sessions

`trove_core::create_document(client, workspace_id, command_id, title).await` explicitly creates a document Item in the fixed `trove` application namespace. It returns `CreatedDocument { key, receipt }`: `key: ItemBodyKey` contains the workspace scope and the canonical Item ID generated by Rust, and `receipt: ItemBatchReceipt` is the original creation receipt. Repeating the same command and title returns the same Item with a duplicate receipt. Creating two documents with the same title creates distinct identities.

Creation commits the organization metadata and an empty, independent body together. It does not open a session or select the body for synchronization. Titles, JSON properties and graph edges belong to the organization; body text belongs to its own Loro document. Metadata contains `body_ref`, which equals the Item ID, rather than embedded body text.

`trove_core::ItemDocumentSession::open(client, workspace_id, item_id).await` observes and edits that existing Item without changing its body's selection. Use this entry point for remote HTTPS or `viaRemote` clients. `open_selected(client, workspace_id, item_id)` first selects the body on the addressed local Owner and then observes it; remote selection is rejected with `PermissionDenied` and the error is propagated. Choose the entry point from the caller's intent. Neither entry point creates a document or maps a freeform name to an ID. There is no namespace override. Pass `client.clone()` when retaining the caller's handle.

- `states()` returns owned `ItemDocumentUiState` snapshots with separate metadata, body, `title_save` and `body_save` fields. Readers are independent and may coalesce intermediate updates; the stream does not keep the session alive and preserves native `Send` and local WASM behavior.
- `save_title(command_id, title)` and `save_title_expected(command_id, ItemVersion, title)` return `ItemMutationResult` and use the organization version.
- `save_body(command_id, text)` and `save_body_expected(command_id, ItemVersion, text)` return `ItemBodyMutationResult` and use the body's independent version.
- Each save channel retains its own command, expected version, original receipt and outcome. Identical retries retain their original version; a conflict or unknown outcome on one channel does not replace the other's state. An unknown result requires an explicit retry of the original command.
- `close().await` idempotently cancels and drains this session's work.

An unloaded body is different from an initialized empty body. Only `open_selected` selects it while opening; importing organization metadata does not initialize remote body text. New body edits require `ItemBodyAvailability::Ready` and a live document Item. Deletion hides the Item without discarding body history or receipts; restoring it reuses the same body.

A session owns a client handle but does not own client shutdown. Closing or dropping it leaves the parent client and sibling sessions usable, and keeps the body's persistent local selection. Closing the parent client closes its sessions. Dropping a session triggers shared-kernel cancellation; use explicit `close().await` when cleanup must finish before continuing.

The crate re-exports the shared Item body, metadata, version and receipt types, `ItemDocumentUiState`, `ItemDocumentSaveState`, `ItemDocumentUiOutcome`, `UiError` and `UiPhase`. Business state, conflicts, persistence and cancellation remain in Weft.

## Dependencies and validation

The Rust toolchain is pinned in `rust-toolchain.toml`. All Weft crates, the UniFFI runtime/macros and the standalone generator resolve from one published full Weft revision, with the resolved graph recorded in `Cargo.lock`. Apple video also requires `apple/WeftMedia` in that actual source. Archive bindings use `weft-archive`; native libarchive is enabled by the Apple `native-file-bindings` feature. No product depends on the demo or owns a fork checkout. Trove's Apple and Web generators locate the existing `tools/weft-bindgen` in the actual Cargo source.

Document integration tests use real SQLite to cover explicit and idempotent creation, observation without selection with editing still enabled, fixed application and workspace isolation with reused titles and command IDs, file-backed recovery, independent title/body versions and outcomes, expected-version conflicts, deletion/restore, independent close, and drop cancellation while an owned native stream survives. Two-replica tests copy one creation and its body initialization before editing the same Item ID on both nodes; organization-only synchronization leaves the body awaiting initialization. Library integration tests cover namespace isolation, multi-parent links, Entry reordering and keyset pagination. The [local import contract](crates/trove-management/tests/local_import_contract.rs) exercises Management with the real local-import process, SQLite and CAS: hierarchy, empty folders, parent attachment, paged mappings, distinct Items sharing bytes, verified large files, detached execution observers, pending and running cancellation, normal process exit and source preservation. Its running cancellation case uses real provider Read backpressure and the existing CAS queue to hold a file before sealing, after its root Item has committed. It verifies that cancellation waits for owned work, retains that root, publishes no file or Ready fact, drains the original ingest and withdrawal, removes scratch, releases the staging owner and closes the actual plugin normally. Temporary databases use the platform's existing `tempfile` testing pattern and are removed after their owners close.

Organization test replication carries the source's persistent space `epoch` through manifest pages, persists each manifest, and transfers its actual fragments in chunks of at most 256 KiB before checking durable receipts. Its logical writer prefix is separate from each body's native version vector. The tests retain the independent body initialization, edit, receipt and recovery assertions; organization receipt durability does not assert body availability.

Additional cancellation and cleanup after observer loss reuse Weft's [durable ingest process contracts](https://github.com/EverglowStudio/weft/blob/d52e4076cd3f65e7e10001ded53904484241938c/crates/weft-ingest/tests/process_contract.rs), including `cancel_wait_joins_provider_and_writer_after_observer_is_dropped` and `abandoned_cancel_and_close_observers_retain_sql_and_cleanup_joins`. Source refusal and range/close behavior reuse the [local-import contracts](https://github.com/EverglowStudio/weft/blob/d52e4076cd3f65e7e10001ded53904484241938c/plugins/local-import/tests/contracts.rs); the real non-UTF-8 filename fixture requires a supporting Linux filesystem. These are shared runtime/provider contracts, not claims of a live user-library run. The native CI command builds the provider at the locked Weft revision, supplies its executable and artifact, and runs the local-import product contracts. From the repository root, run the native suite and the workspace WebAssembly check (which requires the `wasm32-unknown-unknown` target).

```sh
bash tools/ci.sh native
bash tools/ci.sh wasm
```

The native media composition, remux and image-preview contracts also require the existing synthetic media corpus and trusted tools. Set `WEFT_M10_CORPUS` to the corpus whose `manifest.json` has SHA-256 `13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7`; the video tests verify the `video-1080p` sample against that manifest. Set `WEFT_M12_IMAGE` to its `image/large-tile.tif`, `WEFT_M12_DERIVE_EXECUTABLE` to a `weft-media-derive` binary built from the same pinned Weft revision, and `WEFT_M10_FFMPEG`, `WEFT_M10_FFPROBE`, `WEFT_M10_VIPS`, `WEFT_M10_VIPSHEADER`, and `WEFT_M10_PYTHON` to their installed executables. Missing inputs fail these contracts. Cases sharing the process-wide media-worker permit serialize within their test binary; their internal concurrency and cancellation assertions remain active.

Catalog product contracts use real SQLite, the existing host platform socket, and the actual `trove` CLI binary. They cover indexed schema installation, public identities without people, person/identity/work/file/tag relations, unique work pagination alongside explicit source assertions, combined author/tag/property filters, node scopes, title/time/shuffle ordering, strict query JSON, cursor binding, directory isolation, deletion/restoration and reopening:

```sh
cargo test --locked -p trove-core --test catalog
cargo test --locked -p trove-host --test catalog_product
cargo test --locked -p trove-management --test catalog_cli
```

The Management local import cases are ignored in ordinary test runs. After exporting both provider inputs, run them explicitly and serially; missing inputs fail the contract:

```sh
cargo test --locked -p trove-management --test local_import_contract -- --ignored --test-threads=1
```

Cargo configuration limits builds to two jobs, disables incremental compilation, and fetches Git dependencies through the Git CLI. Provider packages, the Browser contract and the receiver are separate Cargo workspaces; their README files contain their own validation commands.

Use the checked-in manifests and lockfiles. Follow the linked Apple and Web instructions for bindings and host validation; native tests alone do not validate browser, device, mounted-filesystem or live-provider behavior. Keep generated artifacts, account data, databases, CAS content and credentials out of Git. Use English Conventional Commits and linear history for contributions.

## Derived metadata views

`Library::views()` borrows the existing Client and exposes immutable `trove:native` and `trove:date_type` definitions, `open`, bounded `page`, and exact `lookup` requests. `QuerySpec` contains matching semantics and versioned references; `ViewDefinition` separately declares result units, a finite tree, captured timezone, naming and ordering. `trove catalog views`, `view-open`, `view-page` and `view-lookup` expose the same typed Rust interface; page/lookup requests are JSON on stdin.

The `date-type/YYYY-MM-DD/` view groups members by their Shanghai import day (latest import, then first import). Each day lists `other/` first, even when empty, followed by direct video files. Provider-specific creator and Work grouping applies only inside `other/`. Distinct bindings keep their identities and deterministic collision suffixes. The layout changes neither the source files nor their permissions. Saved presets reopen with the current layout, whose compiled digest triggers a new mount generation.

`Library::view_store()` stores unified app and mount view specifications in ordinary `trove:view` Metadata Items. Call its independent `initialize()` once, then use `create`, `replace`, `get`, bounded `list`, `set_enabled`, `remove`, `save_as`, and `preview_mount_diff`. Each record stores one atomic `ViewSpec` (`version`, `name`, `source`, `query`, `presentation`, `actions`, and optional `mount: Option<ViewMountSpec>`) alongside an independent `enabled` flag. Only enabled views with `mount.publish == true` are publishable as Finder/mount trees, and mount change detection tracks `mount.mount_plan_digest()` so app-level edits (`name`, `presentation`, `actions`, or app `query`/random seeds) never rebuild a mount. Writes use the existing command receipts and optional expected version. Both writes and reads validate the complete specification within the existing 16 KiB Item property limit. `open_mount`, `page_mount`, and `lookup_mount` bind an embedded mount plan to the current read version; disabled programs remain readable through the same exact query engine.

The opt-in `published_works::definition` preset lists Works by their own Published instant descending, then title and UUID, with missing instants last. Display dates fall back from Published to ContentCreated, and opening a Work expands its representations. Persisted view definitions do not create a materialized view or a background task.

Groups, final-unit membership, threshold probes and Work binding expansion use shared SQL selection pages. Properties hydrate at most 128 selected Item or Edge owners with the page generation. Dates select sources before reduction; strict `first_import >= 2026-06-01` uses the shared half-open `CalendarRange`, admitting civil dates and instants through the captured `Asia/Shanghai` timezone. Publication naming uses the fact's source offset and precision independently. A whole Work expands all selected primary/attachment/ugoira assertions through continuation pages, retaining independent binding identities even when bytes are shared.

Directory keys preserve view, node and group identities across renames and refreshes. Readable mount names use bounded NFC components and resolve collisions in stable identity order. A changed generation rejects continuation. UI views page the live query, and mounts publish complete read-only directory generations.

Creator names use at most two bounded first-related batches over the selected page, with explicit creator/uploader roles and the selected creator constrained in SQL. Scalar group names carry the complete typed EAV digest; lookup fetches matching full keys and checks the complete safe name. Source-dependent groups constrain each candidate source before date reduction. Calendar groups retain predicates on the final projected unit.

Artifact selections can use `Representations` to page only their own matching bindings. A direct Representation query uses `Match::Representation { artifacts, binding }` with an Artifact query reference and an explicit terminal assertion predicate. Groups, adaptive counts, calendar filters and pages select distinct `(Artifact, binding Edge)` pairs in shared SQL. Binding dates explicitly use `AssertionOwner::TerminalEdge`; `Unit` retains anchor semantics. A direct Occurrence query uses `Match::Occurrence { sources, path, file }`: Source Item anchors and explicit Source-to-Path-to-File steps. It preserves each Source and terminal Edge even when paths and Files coincide. Its `Occurrences` leaves use same-Source original paths and complete Source/Path/Edge name suffixes.

Trove compiles a saved definition and its expanded query against one live ItemSpace version on the existing Owner. A change during compilation invalidates the candidate. The mount catalog stores the completed directory occurrences and file metadata, then publishes the generation. Finder pages and lookups read those entries directly. Accepted leases and open files keep the previous generation readable through a refresh. `TroveHost::view_failure` reports typed candidate errors while the published generation continues to serve readers.

Source-tree native views (declared by plugins via `ProviderLayout::SourceTree`) use actual source View UUIDs as namespaces, then shared SQL child pages over original Source-owned paths. They preserve repeated Source rows and require live Path-to-File witnesses. Namespace and file lookup use exact identities with one bounded Source-property hydration per page. Directory lookup uses `DirectoryHash` over the same Source's indexed `trove:source_dir_components` String/Many array, constrained to the exact parent and live File witness. All bounded hash collisions are returned for complete safe-name verification; it never scans all paths or reverses display normalization. Import mapping v8 writes full paths and raw components together and rejects v7 destinations/pending payloads without migration. Direct video leaves use the binding's original filename and complete stable identity. Source directory hashes and three-UUID file occurrences use canonical unpadded URL-safe Base64 so nested paths retain every identity bit with shorter suffixes. Optional SourceLabel tokens are omitted without an explicitly selected namespace; neighboring Sources never supply a label. Native namespace directories use their actual View title and UUID.

## License

Trove's original source is available under the [MIT License](LICENSE).
The [PDQ implementation](crates/trove-media-analysis/src/pdq.rs) retains
Meta's BSD 3-Clause notice. See the [media analysis notes](crates/trove-media-analysis/README.md)
for the sources of the algorithms. Separately supplied media dependencies
retain their respective licenses.
