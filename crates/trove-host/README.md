# Trove native file host

`trove-host` composes `weft-file-host` and `trove-management`. The
`trove-daemon` executable owns their native lifetime. P17 keeps all account,
this crate adds no alternate management API or persistent facts.

`TroveHost::initialize(Config)` creates a fresh library and initializes P17's
schema through `ManagementStore::open`. `TroveHost::open(Config)` first uses
the shared strict existing open, requires P17's metadata table, and lets P17
validate all its tables/version. An existing shared-only library is rejected,
not silently converted into a Trove library. Config contains the shared file
host config and an optional verified P06 `RouteEngineConfig`. None uses the
existing direct runtime; proxy routes require the pinned engine. No provider,
account, fallback route or recovery attempt is chosen automatically.

`files()` and `management()` return the same service instances. Register the
real local-import plugin on `files()` and attach its handle to management.
`listen()` starts `management.sock` with P17's typed Connect server and
`platform.sock` with the existing core UDS server, in the private 0700 data
root. The local OS boundary authorizes these endpoints. P17 rejects forwarded
remote/pair headers. The ordinary `run` command adds no TCP listener.
Same-instance callers use Rust; IPC callers use the existing typed
Connect API and `trove --socket …` CLI.

The platform socket serves existing Item/route/relay controls. File-byte reads
use the same-instance Rust API below. macOS mounting is an explicit additional
lifetime, described below; no HTTP player listener is added.

`read_file(workspace_id, item_id, offset, length)` fixes app_id to `trove`,
checks Item/Ready and uses the shared verified CAS reader (maximum 256 KiB).
The P12 completion observer wakes the same Owner after SQL and cleanup,
including partial-publication failure and dropped waiters. Notification is
not a commit acknowledgment. Sidecar fields remain P09 observations; JSON
sidecars encountered in a directory are imported as ordinary immutable files.
Names are real provider names or the explicit P17 source entry name.

`close()` stops ordinary UDS admission. If a mount is active, it first drains
publisher syscalls and releases the publisher's mounted root descriptor, then
requests that exact OS unmount, drains the shared mount host and joins its
separate loopback listener. It then drains the UDS listeners, P17 executions
and ingest, and closes the shared host with its logging last. The owned shared
join survives an abandoned close observer and returns the same typed errors
on repetition.
The daemon selects listener/Owner/logging failure alongside SIGINT/SIGTERM
and follows that close path before returning an exit status.

## Running

Build/package creation belongs to the parent integration queue. For an
already-built daemon and verified provider artifact:

```sh
trove-daemon --data-root /private/path/new-library init
trove-daemon --data-root /private/path/new-library run \
  --local-import /path/to/weft-local-import \
  --local-import-artifact local-import:EXACT_BUILD_DIGEST
trove --socket /private/path/new-library/management.sock plugins
```

Run prints one JSON object with the two socket paths to stdout; diagnostics
go to the single P07 log owner and stderr. Credentials and root context are
supplied through P17's existing stdin interface, never daemon arguments or
logs. Its CLI documents `resolve-local`, `job submit`, `job start --anonymous
--local --context-stdin`, `job wait`, `job cancel` and `job mappings`. Reopen
preserves state but requires explicit plugin registration and job start with
fresh context. `--staging-bytes` is the raw staging budget; CAS copies require
additional disk space. `--mihomo-archive` enables the existing pinned engine
on its supported platform; it does not download or replace that engine.

## Prepared verification

After integrating P17/P18 and the parent's fixed Weft dependency, set both
`WEFT_LOCAL_IMPORT_EXECUTABLE` and `WEFT_LOCAL_IMPORT_ARTIFACT` to the same
centrally built P09 binary/manifest. From Trove:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host --test local_product
```

The source contracts use real local-import, P17 Connect and core Connect,
then read imported bytes through the Trove host. They check nested directories,
sidecar files, UUIDs, hashes, scope, Owner refresh, cancel and reopen. A second
contract starts the actual `trove-daemon` test artifact, verifies explicit
initialization, contacts its management socket and sends SIGTERM before
reopening the database. Tests do not compile providers or install tools.
These import/read contracts do not establish FSKit or Finder/TextEdit/IINA
acceptance. The mount contracts below must be verified separately.

## Explicit macOS mount API

After `TroveHost::open`, use `initialize_mount(mount::Config)` once for a new
catalog/writeback domain, or `open_mount(mount::Config)` for strict existing
reopen. Both methods perform the real mount and return `mount::Mounted` only
after OS and shared-host verification. They never initialize a Trove library,
create a root Item, repair a schema or infer a mount identity. Only one mount
attempt is admitted per Trove host; close and reopen the host for another run.
Reopen also requires the exact mount's existing root occurrence before opening
the shared publisher, so an existing schema cannot silently admit a new mount ID.

Config supplies the explicit workspace, existing folder Item UUID, canonical
mount UUID, volume name, uid/gid, catalog/cache/writeback limits and an existing
empty mount directory owned by the current effective user. The directory must
be absolute, canonical, UTF-8 and outside the library root; spaces are supported.
It is neither created nor deleted by the mount runtime. `app_id` is fixed to
`trove`. The optional remote client is an explicitly authenticated existing
Rust connection. CLI mounts currently use local versions; they do not invent
remote pairing or select a network source.

The same `FileHost`, Owner and CAS are used by management, reads and the mount.
`FileHost::initialize_mount` / `open_mount` compose the shared P13 catalog, P14
fixed-version cache, P15 writeback and P16 publisher. Product code contains no
parallel catalog, writeback or file-byte implementation.

Each attempt owns a fresh `127.0.0.1:0` TCP listener and a private random bearer
credential. It registers the existing typed `weft_mount_bridge::rpc::register`
router with mandatory authentication on every method, including
`CompleteCallback`, and serves it with `weft_core::server::serve_tcp_service`.
The extension's existing ordinary/completion connections remain independent.
No token, listener URL or resource URL is exposed through `Mounted`, startup
JSON, errors or logging.

The runtime invokes `/sbin/mount -F -t weftfs RESOURCE_URL MOUNT_DIRECTORY` as
an argument vector and privately drains bounded stdout/stderr. It requires a
successful child exit, the exact path/resource/type in the actual OS mount
table, and `statfs` reporting `weftfs`. It then calls the owner-only
`MountHost::attach_mounted`, which reuses the ready extension's original
Bootstrap PID, start identity and nonce and performs the shared strict attach.
The daemon never manufactures that identity. NativeReady alone is not mounted.

Call `TroveHost::close` for shutdown. The order is:

1. Await owner-only `MountHost::prepare_unmount`: stop and join the publisher
   scheduler, drain accepted publisher syscalls and their actual native replies,
   and release its mounted root descriptor. Normal preparation keeps ordinary
   sync/flush, Begin/Complete, Reclaim and Detach RPCs available; it does not mark
   the native session detached or drained, or clear a prior fatal failure.
2. Request `/sbin/umount` only for the exact owned path/resource still present
   in the actual mount table, with the expected `weftfs` type and no child mount.
   The path is the canonical directory already verified at startup. Cleanup
   does not query mounted metadata, which can fail after a service error; all
   startup identity checks still apply. Keep mount HTTP alive throughout the
   OS unmount, verify the table afterward, and retain any command/check failure.
3. Await `MountHost::close`: native detach or proven process exit, P16,
   retained replies, handles/leases, P15 and P14 must really drain.
4. Stop and join the dedicated mount listener.
5. Join ordinary UDS/P17 work and run the existing `FileHost::close`, including
   same-instance read tasks, ingest/plugins, Owner, CAS, Store and logging.

The early UDS cancellation is independent of mount HTTP. The later repeated
shared mount close returns the retained result; it does not redo the mount.
Child supervision and close are owned tasks. Dropping an opening or close
observer cannot detach their cleanup. Startup cancellation may terminate and
reap only the mount command's own `Child`; the extension and unrelated
processes are never killed. A failed mount or Attach preserves its original
error while attempting cleanup of any actual volume it installed. Preparation
errors are retained in the same error chain and still lead to the exact owned
OS unmount attempt and the remaining drain steps.

Failed/busy unmount is an error, not permission to stop HTTP. If Bootstrap
occurred without an OS mount, or native quiescence cannot yet be established,
close remains pending until the original native session reports Detach or its
registered OS exit is observed. Socket loss, elapsed time and an absent mount
table entry do not substitute for that evidence. Keep the Tokio runtime alive
until close completes. `wait_mount_stopped` observes errors without requiring
UDS listeners; `wait_stopped` also watches the mount when UDSs are running.

## Mount commands

The production WeftFSKit app/extension must already be centrally generated,
built, signed, installed and enabled. The daemon performs none of those steps.
Create the Trove library and root Item using the existing explicit APIs first,
then provide all identities and the existing directory:

```sh
trove-daemon --data-root /private/path/library mount-init \
  --workspace-id library --root-item-id ROOT_ITEM_UUID \
  --mount-id MOUNT_UUID --mount-path '/Volumes/Trove Library' \
  --volume-name 'Trove Library' --uid 501 --gid 20

# After a completed close, reuse the exact existing domain configuration.
trove-daemon --data-root /private/path/library mount \
  --workspace-id library --root-item-id ROOT_ITEM_UUID \
  --mount-id MOUNT_UUID --mount-path '/Volumes/Trove Library' \
  --volume-name 'Trove Library' --uid 501 --gid 20
```

Both commands accept the existing `run` provider and route flags. Cache and
writeback budgets are explicit CLI options with bounded defaults; CAS storage
is additional. Startup JSON is printed after Attach and includes the two UDS
paths plus `mount_path`, `mount_id` and `mount_session`. SIGINT/SIGTERM during
startup or operation enters the same owned close path. The original `init`
and `run` command contracts remain available on native Unix.

## Prepared mount verification

After central dependency wiring, the `mount::` unit contracts exercise real
SQLite, actual authenticated HTTP for all 30 routes, strict missing-domain
reopen, dropped startup/close observers, and actual owned child failure and
cancellation. The HTTP contract also drops a preparation observer, repeats
preparation, and verifies that ordinary GetRoot and authenticated Complete
responses still arrive before mount close. The mount-table parser contract
tests only selection/rejection; it cannot produce a public `Mounted` value.
No unit test emulates a successful FSKit mount or fakes an extension PID/nonce.

The opt-in integration contract invokes the real signed production extension,
verifies mounted I/O, create/rename/unlink and an old file descriptor, abandons
a close observer, then strictly reopens and remounts the same persisted domain:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host --lib mount::
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host \
  --test native_mount -- --ignored --exact actual_fskit_mount_write_old_fd_close_and_strict_reopen
```

A separate opt-in cleanup contract also uses the real extension and strict
Attach. The existing authenticated Disconnect RPC then triggers a host failure.
It checks that mounted metadata is unavailable, ordinary OS unmount still
completes using the exact table identity, and repeated close retains the
original failure after native drain:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host --lib \
  -- --ignored --exact mount::tests::actual_failed_mount_metadata_still_allows_exact_owned_unmount
```

Run these only through the central queue. No build, test, generation, signing
or mount has been run in this candidate worktree. Finder/TextEdit/IINA and
reply-loss/process-exit acceptance remain part of the existing P18 acceptance;
the prepared contracts do not claim those results.
