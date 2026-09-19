# Trove

File application, developed through [Weft Workspace](https://github.com/EverglowStudio/weft-workspace).

This repository implements Rust document sessions and a typed Item library in `crates/trove-core`. The library exposes folder/document/file metadata, direct parent/child queries, graph mutations and native directory import. It is not a complete Trove product. Standalone product FFI bindings, product host UI, a playback UI and a real Agent are not implemented here.

## Item library

`trove_core::library::Library::new(client, workspace_id)` uses the fixed `trove` application namespace. `apply(command_id, expected_version, mutations)` accepts Weft's typed `ItemMutation` values, including document content, JSON properties and `Link`/`Unlink`. `get`, `children`, `parents`, `state` and `watch` delegate to the typed Client API over the existing direct, IPC or Connect transport. There is no application namespace override or second business protocol.

`children(None, after, limit)` lists graph roots. Supplying a parent lists its direct children; `parents` queries the reverse direction. Cursors are opaque and scoped to the original query. These queries never recursively expand all graph paths. Adding a `Link` gives an existing Item another parent without changing its identity or deleting its previous links. Metadata synchronization alone does not imply that this node has the file bytes.

`watch()` is an owned Rust stream of `Result<ItemSpaceState, ConnectError>`. It follows the borrowed Client's lifetime. Dropping a Library does not close the Client or Owner.

`Link` requires an `ItemOrderTarget`: `Start`, `End`, `Before { edge_id }`, or `After { edge_id }`. `ReorderEdge { edge_id, order }` changes only that edge's position within its parent; the same Item can have a different order under another parent. `children(Some(parent), ...)` returns the replicated order from SQL and exposes each edge's canonical uppercase hex `position`. Roots have no manual sequence, and `parents` remains an identity listing. Cursors are live keysets; restart pagination on a watch change rather than assuming a snapshot survives reordering.

## Native directory import

`Library::local(owner, workspace_id)` enables `import_directory(source, parent)`, where `parent: Option<String>` selects an existing parent Item or a new graph root. Configure the Owner's CAS once with `Owner::attach_files`; opening its `FileStore` belongs on a native blocking worker.

Every import creates a root folder using the selected directory's name, preserves relative hierarchy and empty folders, and creates distinct Items for files even when their content hashes match. File descriptors initially use `application/octet-stream`. There is no MIME sniffing, old file-store migration, path closure table or EAV implementation.

Imported edges explicitly use `ItemOrderTarget::End`, preserving their committed scan order under each directory. Filesystem enumeration is not a locale-aware name sort. Users can reorder the imported edges through the same Library operations; the positions persist and synchronize with the graph.

The importer opens and inspects directories on blocking workers. It retains one directory iterator, rejects repeated directory identities, and bounds traversal by Weft's Item space capacity. Each source entry must have a UTF-8 name and be a regular file or directory. Symlinks, special files, inaccessible entries, detected directory changes and sizes outside SQL's signed 64-bit representation fail explicitly. There is no 8 MiB file quota. The import is a live, bounded traversal, not an atomic filesystem snapshot, and actual file capacity depends on the host filesystem and available space.

File bytes go through `Owner::files()` and `ManagedFiles::import_file`. The root is committed first, followed by batches of at most 64 nodes and their parent edges. Requests are checked against Weft's 1,024-mutation and 2 MiB command limits. After each successful metadata batch, `Owner::item_mark_local_ready` rechecks each file's CAS content and persists this node's availability. New files remain unselected by default; import does not start downloads.

`import_directory` returns a `DirectoryImport` handle:

- `states()` yields independent, coalescing `ImportProgress` snapshots and ends at the terminal phase. Counts distinguish committed Items from verified local files.
- `cancel()` or `cancellation_token().cancel()` requests cancellation. Large-file scans observe cancellation between bounded blocks, and the importer awaits their cleanup. A submitted metadata transaction is awaited and recorded; its committed files finish their local verification before the next batch boundary. Owner shutdown also stops scans and drains the file worker.
- `wait().await` returns an `ImportReport` for success, cancellation or failure. It retains the root ID, committed Item and Ready counts, every committed batch receipt, relative path/Item ID mapping and a typed error. A local verification failure cannot produce `Complete`.

Dropping an import handle, its wait future or a progress stream only detaches that observer. Explicit cancellation or Owner shutdown stops further work at a boundary; `wait` confirms the importer has finished draining its own work. Cancellation and errors can leave committed partial metadata or verified, unreferenced CAS blobs. The importer never deletes source files, user data or leftover CAS content. Retrying an import creates a new root; the returned receipts audit the completed batches rather than implementing a directory-resume protocol.

The Library uses the fixed Weft revision and lockfile committed with this implementation, including `CancellationToken`, `Owner::files` and `Owner::item_mark_local_ready`. Native directory import requires an attached CAS; WASM supports the shared metadata API but does not implement local filesystem import or local CAS downloads.

## Document sessions

`trove_core::DocumentSession::create(client, workspace_id, document_id).await` creates a session in the fixed `trove` application namespace. There is no namespace override. The client is a `weft_core::client::Client`; pass `client.clone()` when retaining the caller's handle.

- `states()` returns a stream of shared `DocumentUiState` snapshots. Readers are independent and may coalesce intermediate updates. The stream is owned, does not borrow or keep the session alive, and preserves native `Send` and local WASM behavior.
- `edit(command_id, title, text).await` uses the observed version. Identical retries retain the original command version.
- `edit_expected(command_id, expected_version, title, text).await` submits a draft against its starting version, surfacing stale-version conflicts.
- `close().await` idempotently cancels and drains this session's work.

A session borrows the client's lifetime: it owns a client handle but does not own client shutdown. Closing or dropping a session leaves its parent client and other sessions usable. Closing the parent client closes its sessions. Dropping a session triggers shared-kernel cancellation; use explicit `close().await` when cleanup must finish before continuing.

The crate re-exports `DocumentUiState`, `DocumentUiOutcome`, `DocumentPeerVersion`, `DocumentKey`, `DocumentSnapshot`, `DocumentAck`, `UiError` and `UiPhase`. State, conflict handling, persistence and cancellation come directly from Weft.

## Dependencies and validation

The Rust toolchain is pinned in `rust-toolchain.toml`. Both Weft dependencies use the same full Git revision declared in the root `Cargo.toml`; `Cargo.lock` records the resolved graph. The crate does not depend on the demo or declare a separate UniFFI dependency. The demo supplies the existing single FFI host.

Document integration tests use real SQLite to cover fixed application and workspace isolation with reused document/command IDs, file-backed recovery, expected-version conflicts, independent close, and drop cancellation while an owned native stream survives. Library integration tests additionally exercise real SQLite/CAS hierarchy, empty folders, local availability, multi-parent links, keyset pagination, bounded batches, cancellation and partial failure reports. Temporary databases use the platform's existing `tempfile` testing pattern and are removed after their owners close.

The Item integration passed 16 native tests on macOS, WASM compilation and the workspace-selected Clippy rules. The Linux filesystem fixture for non-UTF-8 names was not run on macOS; Unix name validation is separately tested without creating an invalid filename. Cross-repository and browser evidence is recorded in the workspace Item implementation. The committed lockfile pins the standalone dependency graph. Run:

```sh
cargo test --locked
cargo check --locked --target wasm32-unknown-unknown
```

Cargo configuration limits builds to two jobs, disables incremental compilation, and fetches Git dependencies through the Git CLI. Cross-repository validation and build-cache coordination belong to the workspace.

Development conventions, architecture, plans, validation records, and cross-repository scripts are maintained in the workspace [documentation](https://github.com/EverglowStudio/weft-workspace/tree/main/docs) and [contribution instructions](https://github.com/EverglowStudio/weft-workspace/blob/main/AGENTS.md).

Commit and push changes here before updating the workspace submodule pointer. The workspace pins exact commits; a branch name alone is not a version lock.
