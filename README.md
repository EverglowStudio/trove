# Trove

File application, developed through [Weft Workspace](https://github.com/EverglowStudio/weft-workspace).

Trove implements Rust document sessions and a typed Item library in `crates/trove-core`. The library exposes folder/document/file metadata, direct parent/child queries, graph mutations and native directory import. `crates/trove-ffi` provides shared typed media bindings. The React Web host and Tuist iPhone/iPad/Mac Catalyst host display images, video and archive pages, observe Rust state, read bounded bytes and drain resources on close.

Images support fit, zoom, pan, animation where the platform decoder supports it, and four selected-file thumbnails at a time. Archive controls expose paged, double-page, right-to-left and bounded vertical-strip reading. Web supports CBZ; native libarchive also supplies RAR/7z pages. Unsupported formats and oversized decode plans remain explicit. Selected files are not a directory page source. Safari GIF decoding is unsupported in the recorded production run.

`TroveLibrary` adds paged browsing and fixed-version reads; native hosts open provisioned stores and resolve existing NAS pairings in Rust. The accepted [M12–M15 media scope](https://github.com/EverglowStudio/weft-workspace/blob/main/docs/implementations/weft-platform/2026-09-20-provider-fskit-library/M15-acceptance.md) includes NAS playback, mounted-file reads and explicit image preview/video remux through enabled host services, preserving the original. P23's per-provider account, ingest, recovery and product playback acceptance remains incomplete.

Apple video uses Weft's libmpv/ANGLE adapter over the existing Rust byte source. Its minimum H.264/High10 product loop has been validated on Catalyst and Simulator; the remaining original-container and video matrix checks are recorded in the [Apple video notes](apps/apple/VIDEO.md). Web video uses the native element or bounded MSE remux path, including tested MKV audio-track selection. The actual supported inputs, pixel, cancellation and close evidence are recorded separately for Chrome, Safari, Simulator and Catalyst; these results do not establish every format or total process/GPU memory usage.

See [the media binding contract](crates/trove-ffi/README.md), [media UI contracts and support matrix](tools/media-ui/README.md), [Apple build/runtime instructions](apps/apple/README.md), and the [video validation scope](apps/apple/VIDEO.md).

## Native management

[`trove-management`](crates/trove-management/README.md) provides typed Connect management and the `trove --socket PATH` CLI for accounts, sources, subscriptions, associations, credentials, provider execution and durable ingest. Native execution, cancellation and close are owned by Rust. Credentials use the same store's account-private data and synchronize through explicitly authorized existing pairs; each Management instance consumes its local accepted version. Browser session observation uses a persisted account/profile/tab binding and site permission. Within one previously selected profile, Management can enroll a unique enabled account from an already permitted, declaration-matching page selected from the complete tab list. When a watched page disappears or changes, it rediscovers a matching page, drains the old subscription and capture, then updates the same binding with a revision check. Ambiguous selection, disabled bindings and unconfirmed credential writes are not overridden. Saving, synchronization and website authentication remain separate states. Route configuration stays local to its configured node.

[`trove-host`](crates/trove-host/README.md) composes the same-node Weft FileHost with management and private Unix endpoints. `trove-daemon init` explicitly creates a new store; `run` strictly opens an existing one. Local import uses the real provider, durable ingest and shared CAS, and same-instance reads return bounded verified bytes. Closing the host drains management and transports before the shared Owner and file store. macOS mounting is available through explicit mount APIs. `trove-nas` serves the existing authenticated LAN file protocol for paired Library reads; ordinary `trove-daemon run` still adds no TCP player listener.

## Item library

`trove_core::library::Library::new(client, workspace_id)` uses the fixed `trove` application namespace. `apply(command_id, expected_version, mutations)` accepts Weft's typed `ItemMutation` values, including titles, JSON properties and `Link`/`Unlink`; document body text uses the independent Item body API. `get`, `children`, `parents`, `state` and `watch` delegate to the typed Client API over the existing direct, IPC or Connect transport. There is no application namespace override or second business protocol.

`children(None, after, limit)` lists graph roots. Supplying a parent lists its direct children; `parents` queries the reverse direction. Cursors are opaque and scoped to the original query. These queries never recursively expand all graph paths. Adding a `Link` gives an existing Item another parent without changing its identity or deleting its previous links. Metadata synchronization alone does not imply that this node has the file bytes.

`watch()` is an owned Rust stream of `Result<ItemSpaceState, ConnectError>`. It follows the borrowed Client's lifetime. Dropping a Library does not close the Client or Owner.

Item and Entry IDs are canonical UUID strings. `Link` requires an explicit Entry `name` and an `ItemOrderTarget`: `Start`, `End`, `Before { edge_id }`, or `After { edge_id }`. The Entry name is independent of the Item title. `SetEdgeName` changes that name, `MoveEdge` changes its parent, and `ReorderEdge { edge_id, order }` changes only its position within its parent. The same Item can have a different name and order under another parent. `children(Some(parent), ...)` returns the replicated order from SQL and exposes each edge's canonical uppercase hex `position`. Roots have no manual sequence, and `parents` remains an identity listing. Cursors are live keysets; restart pagination on a watch change rather than assuming a snapshot survives reordering.

## Native directory import

`Library::local(owner, workspace_id)` enables `import_directory(source, parent)`, where `parent: Option<String>` selects an existing parent Item or a new graph root. Configure the Owner's CAS once with `Owner::attach_files`; opening its `FileStore` belongs on a native blocking worker.

Every import creates a root folder using the selected directory's name, preserves relative hierarchy and empty folders, and creates distinct Items for files even when their content hashes match. File descriptors initially use `application/octet-stream`. There is no MIME sniffing, old file-store migration, path closure table or EAV implementation.

Imported edges explicitly use the source entry's filename as `name` and `ItemOrderTarget::End`, preserving their committed scan order under each directory. Filesystem enumeration is not a locale-aware name sort. Users can reorder the imported edges through the same Library operations; the positions persist and synchronize with the graph.

The importer opens and inspects directories on blocking workers. It retains one directory iterator and rejects repeated directory identities. `MAX_DIRECTORY_IMPORT_ITEMS = 100_000` bounds this legacy Scanner's single import, including its root, and bounds the BFS queue, visited identities and accumulated report by that input. This is a product-level per-call limit; P10's sharded library has no corresponding total Item limit. P12 durable ingest is the separate path for larger directory imports. Each source entry must have a UTF-8 name and be a regular file or directory. Symlinks, special files, inaccessible entries, detected directory changes and sizes outside SQL's signed 64-bit representation fail explicitly. There is no 8 MiB file quota. The import is a live, bounded traversal, not an atomic filesystem snapshot, and actual file capacity depends on the host filesystem and available space.

File bytes go through `Owner::files()` and `ManagedFiles::import_file`. The root is committed first, followed by batches of at most 64 nodes and their parent edges. Requests are checked against Weft's 1,024-mutation and 4 MiB organization command limits. After each successful metadata batch, `Owner::item_mark_local_ready` rechecks each file's CAS content and persists this node's availability. New files remain unselected by default; import does not start downloads.

`import_directory` returns a `DirectoryImport` handle:

- `states()` yields independent, coalescing `ImportProgress` snapshots and ends at the terminal phase. Counts distinguish committed Items from verified local files.
- `cancel()` or `cancellation_token().cancel()` requests cancellation. Large-file scans observe cancellation between bounded blocks, and the importer awaits their cleanup. A submitted metadata transaction is awaited and recorded; its committed files finish their local verification before the next batch boundary. Owner shutdown also stops scans and drains the file worker.
- `wait().await` returns an `ImportReport` for success, cancellation or failure. It retains the root ID, committed Item and Ready counts, every committed batch receipt, relative path/Item ID mapping and a typed error. A local verification failure cannot produce `Complete`.

Dropping an import handle, its wait future or a progress stream only detaches that observer. Explicit cancellation or Owner shutdown stops further work at a boundary; `wait` confirms the importer has finished draining its own work. Cancellation and errors can leave committed partial metadata or verified, unreferenced CAS blobs. The importer never deletes source files, user data or leftover CAS content. Retrying an import creates a new root; the returned receipts audit the completed batches rather than implementing a directory-resume protocol.

The Library uses the fixed Weft revision and lockfile committed with this implementation, including `CancellationToken`, `Owner::files` and `Owner::item_mark_local_ready`. Native directory import requires an attached CAS; WASM supports the shared metadata API but does not implement local filesystem import or local CAS downloads.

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

Document integration tests use real SQLite to cover explicit and idempotent creation, observation without selection with editing still enabled, fixed application and workspace isolation with reused titles and command IDs, file-backed recovery, independent title/body versions and outcomes, expected-version conflicts, deletion/restore, independent close, and drop cancellation while an owned native stream survives. Two-replica tests copy one creation and its body initialization before editing the same Item ID on both nodes; organization-only synchronization leaves the body awaiting initialization. Library integration tests additionally exercise real SQLite/CAS hierarchy, empty folders, local availability, multi-parent links, keyset pagination, bounded batches, cancellation and partial failure reports. Temporary databases use the platform's existing `tempfile` testing pattern and are removed after their owners close.

Organization test replication carries the source's persistent space `epoch` through manifest pages, persists each manifest, and transfers its actual fragments in chunks of at most 256 KiB before checking durable receipts. Its logical writer prefix is separate from each body's native version vector. The tests retain the independent body initialization, edit, receipt and recovery assertions; organization receipt durability does not assert body availability.

The non-UTF-8 filesystem fixture is Linux-specific; Unix name validation is separately tested without creating an invalid filename. Actual cross-repository, platform and browser verification results are recorded in the workspace Item implementation. The committed lockfile pins the standalone dependency graph. Run:

```sh
cargo test --locked
cargo check --locked --target wasm32-unknown-unknown
```

Cargo configuration limits builds to two jobs, disables incremental compilation, and fetches Git dependencies through the Git CLI. Cross-repository validation and build-cache coordination belong to the workspace.

Development conventions, architecture, plans, validation records, and cross-repository scripts are maintained in the workspace [documentation](https://github.com/EverglowStudio/weft-workspace/tree/main/docs) and [contribution instructions](https://github.com/EverglowStudio/weft-workspace/blob/main/AGENTS.md).

Commit and push changes here before updating the workspace submodule pointer. The workspace pins exact commits; a branch name alone is not a version lock.
