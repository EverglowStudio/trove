# Native mount acceptance fixture

`native_mount_fixture` holds the real Trove host and FSKit mount for manual
Finder, TextEdit and IINA acceptance. It is an opt-in verification example,
separate from the product CLI. It does not run GUI actions or report GUI PASS.
The production FSKit extension must already be built, signed, installed and
enabled through the central queue.

Build only in the central Trove checkout with its formal Weft pin and existing
shared target. From `$WORKSPACE/trove`:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 \
CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target \
cargo build --locked --offline -p trove-host --example native_mount_fixture
```

Prepare a fresh external parent `/private/tmp/p18-gui`, an empty owned mount
directory `/private/tmp/p18-gui/mounted`, and an evidence directory
`$WORKSPACE/.artifacts/p18-mount-central/gui-fixture`.
The library path must not yet exist. These paths are examples for the central
operator to prepare explicitly; the fixture never creates the mount directory
or evidence parent. All paths must be absolute UTF-8 with canonical parents.
The info file must be new and outside the mount and library.

Start initialization and keep this process alive while using the GUI:

```sh
$WORKSPACE/weft-demo/target/debug/examples/native_mount_fixture \
  --library-root /private/tmp/p18-gui/library \
  --mount-path /private/tmp/p18-gui/mounted \
  --info-output $WORKSPACE/.artifacts/p18-mount-central/gui-fixture/initialize.json \
  initialize --workspace-id p18-gui
```

This explicitly initializes a new `TroveHost`, creates one real root Folder
Item in the fixed `trove` namespace, starts the platform/management UDSs, and
calls `initialize_mount`. Only successful real OS mount, table checks and
strict Attach publish the info JSON. It is written atomically without
overwriting a previous file, and the same JSON is printed to stdout. Capture
stderr separately to retain lifecycle/error evidence.

The JSON contains the library/mount paths, space/root Item/mount/public session
IDs, platform/management socket paths, and source metadata. Source metadata
includes the fixture source, compile-time Cargo.lock and running executable
BLAKE3 hashes, package version and effective uid/gid. The central build report
should retain the corresponding Git/source manifests and signed extension
identity. No private mount resource URL or bearer token is returned.

Send SIGINT or SIGTERM to this exact fixture process, using its launcher-owned
process handle. The signal handlers are installed before opening the host.
The driver awaits `host.close()` twice, records both actual results, then reads
the actual OS mount table and requires no mount at or below the fixture path.
It never sends signals to the extension, invokes an extra manual unmount or
deletes library data. First and repeated close use the same owned product
lifetime. Operation, close, repeated-close and final table errors are combined
without skipping cleanup; any error exits nonzero. Exit zero describes only
the driver's lifetime, not GUI acceptance.

After that process has completed, strictly reopen the persisted domain with
the original info file and a fresh output file:

```sh
$WORKSPACE/weft-demo/target/debug/examples/native_mount_fixture \
  --library-root /private/tmp/p18-gui/library \
  --mount-path /private/tmp/p18-gui/mounted \
  --info-output $WORKSPACE/.artifacts/p18-mount-central/gui-fixture/reopen.json \
  reopen \
  --info-input $WORKSPACE/.artifacts/p18-mount-central/gui-fixture/initialize.json
```

Reopen requires the same library path, mount path, `trove` namespace and uid/gid.
It reuses the recorded workspace, root Item and mount IDs with `TroveHost::open`
and `open_mount`. Missing library/domain/schema is an error; it never falls
back to initialization or creates a replacement Item. A new native public
session is expected and is recorded in `reopen.json`.

Both modes use the same fixed configuration: volume name `Trove P18 GUI`, one
million realized entries, 2 GiB disk / 8 MiB resident cache with 8192 blocks,
64 GiB raw staging and dirty limits, 128 write sessions and one million
operations per session. These are limits, not preallocated capacity; CAS needs
additional disk space. No remote client or provider is registered. Future
stdin graph operations are intentionally absent from this fixture.

Keep the process/runtime alive until close completes. As in the product host,
socket loss or a deadline cannot replace actual native Detach/exit evidence.
This source has not been built or run in the worker worktree; central build
and manual GUI evidence remain separate from the earlier actual mount test.
