# Trove

File application, developed through [Weft Workspace](https://github.com/EverglowStudio/weft-workspace).

This repository implements a minimal Rust document entry point in `crates/trove-core`. It is not a complete Trove product. File browsing, on-demand storage and playback remain outside this extraction. Standalone product FFI bindings, product host UI and a real Agent are not implemented here.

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

Native integration tests use real SQLite to cover fixed application and workspace isolation with reused document/command IDs, file-backed recovery, expected-version conflicts, independent close, and drop cancellation while an owned native stream survives. Temporary databases use the platform's existing `tempfile` testing pattern and are removed after their owners close.

The committed lockfile pins the standalone dependency graph. Run:

```sh
cargo test --locked
cargo check --locked --target wasm32-unknown-unknown
```

Cargo configuration limits builds to two jobs, disables incremental compilation, and fetches Git dependencies through the Git CLI. Cross-repository validation and build-cache coordination belong to the workspace.

Development conventions, architecture, plans, validation records, and cross-repository scripts are maintained in the workspace [documentation](https://github.com/EverglowStudio/weft-workspace/tree/main/docs) and [contribution instructions](https://github.com/EverglowStudio/weft-workspace/blob/main/AGENTS.md).

Commit and push changes here before updating the workspace submodule pointer. The workspace pins exact commits; a branch name alone is not a version lock.
