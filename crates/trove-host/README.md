# Trove native file host

`trove-host` composes `weft-file-host` and `trove-management`. The
`trove-daemon` executable owns their native lifetime. Management keeps all account,
source, subscription, explicit account/route selection, external operations and job policy.
The daemon runs the Management API against the same persistent store.

`TroveHost::initialize(Config)` creates a fresh library and initializes Management's
schema through `ManagementStore::open`. `TroveHost::open(Config)` first uses
the shared strict existing open, requires Management's metadata table, and lets Management
validate all its tables/version. An existing shared-only library is rejected,
not silently converted into a Trove library. Config contains the shared file
host config and an optional verified route engine `RouteEngineConfig`. None uses the
existing direct runtime. Proxy routes require the pinned engine. Eligible jobs
resume when their registered provider becomes available.

`files()` and `management()` return the same service instances. Register the
real local-import plugin on `files()` and attach its handle to management.
`listen()` starts `management.sock` with Management's typed Connect server and
`platform.sock` with the existing core UDS server, in the private 0700 data
root. The local OS boundary authorizes these endpoints. Management rejects forwarded
remote/pair headers. The ordinary `run` command adds no TCP listener.
Same-instance callers use Rust; IPC callers use the existing typed
Connect API and `trove --socket …` CLI.

The platform socket serves existing Item/route/relay controls, `CatalogSearch`
(including `CatalogSearch/Readiness`), and authorized local `FileHttp` / `FileService`
blob reads (`weft_core::server::serve_unix_service_with_files`). Callers must
present a host-issued workspace grant in `x-trove-file-grant` (minted via
`TroveHost::grant_file_workspace`, with optional matching `x-trove-workspace`;
missing, unknown, revoked, or mismatched headers fail closed with
`PermissionDenied`), and forwarded `x-weft-pair` / `x-weft-remote` headers are
rejected. The UDS file authorizer derives the workspace exclusively from the
trusted grant, verifies on the local `Owner` that the requested BLAKE3 blob hash
belongs to an alive, `Ready` `File` Item in that exact `"trove"` workspace, and
binds the grant scope onto every issued `FileHttp` read ticket. Every `FileHttp`
GET/HEAD Range read revalidates both grant liveness and the live `Ready` File
Item binding in SQLite, so Item deletion, hash replacement, sync removal, or
`TroveHost::revoke_file_grant` / `TroveHost::revoke_file_workspace` immediately
invalidates already-issued tickets without requiring manual `revoke_file_hash`
calls. Same-instance callers may also use `read_file` directly. macOS mounting is an
explicit additional lifetime, described below; no HTTP player listener is added.

Account-private RPCs use the same platform socket with an explicit host
authorizer. The private OS boundary does not replace the per-account capability;
ordinary Library access does not grant access to credentials. NAS uses its
existing TLS listener and the same loaded bearer authorizer for both controls.

After `listen()`, one automatic credential session observes explicitly configured
browser bindings and the same Management/Owner. It adds no database or business
owner. `browser_credential_states()` returns typed collection, saved/sync and
authentication states; saved or synchronized data is not proof of website
authentication. Browser permissions and account/profile/tab binding remain
explicit prerequisites. A changed account or provider registration invalidates
the current plan, and the old listener is joined before a replacement starts.

`read_file(workspace_id, item_id, offset, length)` fixes app_id to `trove`,
checks Item/Ready and uses the shared verified CAS reader (maximum 256 KiB).
The weft-ingest completion observer wakes the same Owner after SQL and cleanup,
including partial-publication failure and dropped waiters. Notification is
not a commit acknowledgment. Sidecar fields remain local-import provider observations; JSON
sidecars encountered in a directory are imported as ordinary immutable files.
Names are real provider names or the explicit Management source entry name.

`close()` first signals and joins automatic collection, accepted credential
writes and browser listener removal while Management is still available. It then
stops ordinary UDS admission. If a mount is active, it drains
publisher syscalls and releases the publisher's mounted root descriptor, then
requests that exact OS unmount, drains the shared mount host and joins its
separate loopback listener. It then drains the UDS listeners, Management executions
and ingest, and closes the shared host with its logging last. The owned shared
join survives an abandoned close observer and returns the same typed errors
on repetition.
The daemon selects listener/Owner/logging failure alongside SIGINT/SIGTERM
and follows that close path before returning an exit status.

Management's `GetLogStatus` exports the shared bounded diagnostic snapshot into
this host's existing logging dispatch, including active file-task phase and wait
reason. After `listen()`, the existing listener supervisor also exports every
60 seconds, starting after the first full interval. It uses Tokio's
`MissedTickBehavior::Skip`; repeated queries, `wait_stopped()` observers and
rejected repeated `listen()` calls create no additional timers or tasks.
The snapshot is process-wide, follows the host's current filter and queue/loss
bounds, and is not a durable receipt or a claim that a task has drained.
After transport and Management joins, close exports once more before handing
shutdown to FileHost and its logger drain. This final export also runs for a
host that never listened. Repeated close observes the same owned completion;
terminal log-status queries do not enqueue records.

## Running

### Explicit image previews

An embedded native host can call `enable_image_preview(TrustedImageTools).await`
once before `listen()`. The Rust-only input contains absolute `worker_executable`,
`vips`, and `vipsheader` paths. Startup inspects the configured tools and waits for
inspection to finish; it does not search PATH or install programs. Config literals
are unchanged. iOS rejects this capability before inspecting or starting tools.

`image_thumbnail(ThumbnailRequest, CancellationToken)` uses the same FileHost
Owner, ingest runtime and actual CAS root, including an external CAS binding.
The request names the workspace, original Item and exact `(hash, size, media_type)`.
It only executes media derivation's whole-image Thumbnail(1024), frame zero, recipe one. A result
requires the real completed weft-ingest request/target, exact persisted output ItemFile and
local Ready bytes. Compacting/Compacted receipts remain NotReady. The original Item
and CAS are unchanged; the persisted output MIME is not rewritten for display.

The host keeps one admitted operation, with no waiting queue or retry loop. An
observer's Drop signals cancellation; only the owned completion confirms media derivation
withdrawal, provider cleanup and process reap. Close seals admission and joins this
barrier before Management closes the borrowed ingest, then follows the existing
transport/Owner/CAS/logging shutdown. Cleanup causes remain separate from the
primary failure, including nested media derivation, ingest, job and plugin cleanup failures.
Close records each terminal once by operation identity; independent failures with
the same classification remain separate causes.
A cleanup or worker failure seals preview admission and remains in close's report;
there is no automatic retry or unbounded failure history.

`register_image_preview(router)` installs the same capability on an existing
authenticated router after successful enablement. `listen()` also registers it on
the existing private platform UDS. The service rejects remote/pair forwarding
headers, and has only Thumbnail (Accepted, Finished, EOF) and CancelAndWait. The
transient operation identity includes its node, workspace, source and complete
expected file. It is retained until completion and the last observer's release;
unknown/released operations return NotFound, never a drainage acknowledgment.
Metadata preflight runs before the slot is registered. Its VersionChanged/NotReady
business result uses a typed Finished failure without starting media derivation; Accepted only
confirms the slot identity. Structural, authorization and capacity rejection use
Connect errors before Accepted. The first accepted failure remains in close's
report after the transient slot is released.
The caller must retain the stream through Finished and normal EOF. A control
deadline or disconnect cannot prove remote cleanup.

NAS uses the same adapter inside its existing PG/CAS Services and authenticated
LAN router. Enable it with a separate owner-only operator JSON file:

```json
{
  "worker_executable": "/opt/trove/bin/weft-media-derive",
  "vips": "/opt/trove/bin/vips",
  "vipsheader": "/opt/trove/bin/vipsheader"
}
```

```sh
trove-nas --config /private/path/nas.json run \
  --image-tools-config /private/path/image-tools.json
```

The ordinary NAS Config and `NasHost::open` stay unchanged;
`NasHost::open_with_image_preview(config, tools)` is the explicit Rust entry point.
There is no new product role, listener, database, CAS writer or tool-path UI.
The LAN server's existing two-second connection abort cannot discard the owned
preview job: Services joins it before Management/ingest/files close.

The `image_preview_contract` source contract requires the centrally built
`WEFT_M12_DERIVE_EXECUTABLE`, `WEFT_M10_VIPS`, `WEFT_M10_VIPSHEADER`, and existing
`WEFT_M12_IMAGE` input. It checks external CAS, exact MIME rejection, cancellation
before admission, actual PNG output, durable reuse and close/reopen. Slot contracts
check cancellation versus completion, exact operation matching and full cleanup
classification; their controlled completion gates are not media-worker evidence.
Compilation, real tools, NAS deployment and product display require separate
central validation. Whole-image 1024 output does not provide original-resolution
ROI or tiles.

### Daemon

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
go to the single host logging log owner and stderr. Credentials and root context are
supplied through Management's existing stdin interface, never daemon arguments or
logs. Its CLI documents `resolve-local`, `job submit`, `job start --anonymous
--local --context-stdin`, `job wait`, `job cancel` and `job mappings`. Reopen
preserves state. Provider registration can be restored from the explicit startup
manifest below. Submission starts a job by default. Set `start = false` to
supply an explicit route, account or one-shot execution context via Start.
User-paused jobs stay paused when the host reopens.
`--staging-bytes` is the raw staging budget; CAS copies require
additional disk space. `--mihomo-archive` enables the existing pinned engine
on its supported platform; it does not download or replace that engine.

The global `--cas-root /absolute/path/cas` selects the explicit external CAS
for `init`, `run`, `mount-init`, and `mount`. It may appear before or after the
subcommand. Supply the same binding on every invocation: initialization uses
`TroveHost::initialize_with_cas`, and existing opens use `open_with_cas`.
Without this option, the host uses its normal library-local CAS. The daemon
does not persist or discover an external binding or copy bytes between stores.

### Startup provider registrations

`run`, `mount` and `mount-init` accept `--plugins /absolute/path/plugins.json`.
The operator can reuse this file in the same machine's service startup command:

```json
{
  "plugins": [
    {
      "plugin_id": "trove.provider",
      "artifact": "trove-provider:EXACT_BUILD_DIGEST",
      "executable": "/opt/trove/providers/trove-provider",
      "env": {
        "TMPDIR": "/private/path/provider-staging",
        "SSL_CERT_FILE": "/private/path/public-ca.pem"
      },
      "browser_credentials": "/opt/trove/providers/provider-browser-credentials.json"
    }
  ]
}
```

```sh
trove-daemon --data-root /private/path/existing-library run \
  --plugins /private/path/plugins.json
```

Each entry requires the exact plugin ID, artifact, absolute executable path and
an explicit string environment map (`{}` for none). Host does not inherit the
daemon environment. `browser_credentials` may be omitted or null; otherwise it
is an absolute file path containing the original complete browser `Declaration`,
validated by `Management::register` against the provider and artifact. No new
browser rule format, credential material, Account, pairing or watch binding is
stored or created by this configuration. It is operator startup configuration,
not a place for captured credentials; environment values are never logged.

All paths must name existing regular files; executable permission is left to
the OS without a numeric mode gate. The manifest is limited to the existing
1 MiB management control budget, each environment map to 64 KiB and each browser
declaration to 32 KiB. Unknown fields, duplicate plugin/environment keys, invalid
environment strings and relative paths are rejected. The original registry cap
is 64 plugins including a configured local-import; it is independent of the
unchanged sixteen-watch limit. The local-import ID is reserved for the original
`--local-import` / `--local-import-artifact` pair and cannot be overridden here.

Startup registers entries in order through the same Management and plugin SDK Host,
then starts listeners and the existing automatic credential session. A failure
stops startup without retry or fallback and awaits the original Host close,
including previously registered providers, before returning failure. Existing
watch configuration is read from the same library; no tab/account is guessed.
The session remains active for the daemon's lifetime and closes with it. This
does not install an OS service or claim a deployed, permanently running receiver.

## Prepared verification

`tests/diagnostics_contract.rs` uses an actual SQLite TroveHost, the real
Management UDS client and a Task suspended on an owned completion gate. It reads
the host JSONL output to check active phase/wait, dispatch selection, filtering,
loss counters and the final export before logger drain. The separate ignored
contract waits for the production 60-second supervisor interval without issuing
status queries; it also checks repeated listener/wait/close calls. No provider
executable, live browser or PostgreSQL fixture is required for these contracts.
Central verification commands from Trove are:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host --test diagnostics_contract -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host --test diagnostics_contract sqlite_supervisor_exports_waiting_task_without_status_queries -- --exact --ignored --test-threads=1
```

The central queue can check startup configuration and the actual daemon/SDK
subprocess lifecycle with these targets (no live browser or provider account):

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host --bin trove-daemon startup_plugins_
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host --test startup_plugins_contract
```

The integration contract starts, registers, closes and reopens the same library,
then checks that a later registration failure closes an earlier provider before
the daemon exits and releases the library. Its SDK fixture entrypoint is an
ignored test launched only as an owned child by those contracts.

After integrating Management/FileHost and the parent's fixed Weft dependency, set both
`WEFT_LOCAL_IMPORT_EXECUTABLE` and `WEFT_LOCAL_IMPORT_ARTIFACT` to the same
centrally built local-import provider binary/manifest. From Trove:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p trove-host --test local_product
```

The source contracts use real local-import, Management Connect and core Connect,
then read imported bytes through the Trove host. They check nested directories,
sidecar files, UUIDs, hashes, scope, Owner refresh, cancel and reopen. A second
contract starts the actual `trove-daemon` test artifact, verifies explicit
initialization, contacts its management socket and sends SIGTERM before
reopening the database. Tests do not compile providers or install tools.
These import/read contracts do not establish FSKit or Finder/TextEdit/IINA
acceptance. The mount contracts below must be verified separately.

## Product runtime product runtime adapter

`trove-product-runtime --product-runtime-request-fd FD` consumes product converter's
`weft-product-runtime-v2` request from one inherited regular descriptor, with a
64 KiB input/output limit. It supports `check`, `init`, `recover`, `run`, `health`
and `drain` for the exact format `trove-p22-v2-management8-uuid7`.
product converter owns artifact receipts, source/build provenance, instance metadata and
same-format switching; this executable does not mint build receipts.

This adapter only accepts new v2 instances. It does not open or migrate a v1
instance, and historical v1 artifacts and evidence remain separate. The stable
`instance.json` carries only schema/name/role/instance_id/scope/target. One
`active.json` selects the complete artifact/format/generation/generation_sha256
tuple. The generation is 32 lowercase hex; its immutable `generation.json`
original bytes must match the selected SHA-256. Unknown keys and mixed tuples
are rejected. This format requires Integration's jobs2 and Management2 together. The
previous Management1 v2 artifacts and historical root2 conversion capsules
retain their original formats and evidence; they are not aliases for this build.

The explicit `instance_root` is private, canonical and nonsymlink. `data_root`
is exactly `INSTANCE/g/GENERATION/data`, and control stays at `unix:INSTANCE/s`.
An entirely empty data directory passes `check` with `initialized:false` and
`empty:true`; it is not a validated library. A `run` must match both the complete
active tuple and the exact v2 `starting` session. Only this explicit empty run,
or `init` of a wholly empty candidate, initializes `data/library`. `init`
closes the real host and runs the same read-only validation before returning
`initialized:true`, `empty:false`, `closed:true`, `pending:0`. It never changes
the active selection. Candidate `check`/`init` can inspect an inactive binding.
Partial libraries and shared-only databases are rejected without repair.

The generation's exact CAS binding is either internal `library/cas` or an
explicit canonical absolute external CAS root. External bindings require the
ordered `cas-migration` / `cas-writers` pair: existing
`migration.lock` / `active-writers.lock` in one directory, with fixed device
and inode. Internal bindings have no source gates. External libraries must not
contain a second `library/cas`. Objects remain at the external root's original
`objects/aa/bb/hash` paths; this adapter never clones, copies or hardlinks them.

`TroveHost::initialize_with_cas(Config, PathBuf)` and
`TroveHost::open_with_cas(Config, PathBuf)` forward through the same Trove
launch/management/close path to FileHost's explicit CAS methods. FileHost owns
one FileStore shared by Owner, writeback and ingest. These methods do not themselves
claim the legacy gates: their caller must hold the generation's source authority
through actual host close. They are not a preparation-time legacy CAS opener.

`check` keeps the inherited exclusive `writer.lock` open and also acquires the
existing library's `host.lock`, excluding an ordinary Trove host. It refuses
any nonempty SQLite WAL or rollback journal before using an immutable view.
The one SeaORM connection uses SQLite `mode=ro`, `read_only(true)`,
`create_if_missing(false)`, `query_only=ON` and `immutable(true)`. Immutable is
used only under those locks after pending WAL/journal content has been ruled
out; it cannot hide uncheckpointed writes and report success. No normal host,
Store or FileStore open, transaction, DDL, recovery, mkdir or fsync is used.
The read-only pool closes before the check result is returned, and the outer
lock remains owned through JSON serialization and stdout flush.

The checks have separate, limited scopes:

- SQLite's real integrity check and the platform's current schemas, SQL entity
  references and offline state, through `Store::check_offline`.
- Product schemas, record indices/references, receipt envelopes/digests,
  binding references and stored external operation evidence, through
  `ManagementStore::check_offline`. Its documentation describes the boundary.
- Only Ready-referenced CAS, using `Store::offline_ready_files` with a keyset
  page size of 128 and `weft_core::files::check_ready_read_only` against the
  bound CAS root. Every reference size, manifest, chunk and whole-file hash is checked on a blocking worker;
  duplicate hashes and tombstoned Item references are retained.

The platform rejects unapplied/undurable state, downloading files, active job
claims or leases (including expired leases), running jobs and relay revisions
awaiting ACK. Unclaimed pending or paused jobs can remain as durable work.
A `pending:0` result means the offline check found no active ownership or
unsettled state that would prevent opening the library.

`recover` is an explicit finite write operation, separate from normal
`check`/`run` and from the product converter's conversion-log recovery. It requires the selected
tuple and `session_id:"offline"`. An existing session must match that tuple,
have a valid v2 identity and be starting/running/drained/stopped; it need not
already be stopped. An absent session is allowed. Empty or partial generations
are rejected without initialization. The adapter never writes selection/session.

The owned task keeps the inherited writer/source OFDs and one existing host
gate through recovery admission, every maintenance transaction, real pool close,
the final ordinary read-only check and reply flush. Admission retains the same
schema/reference/CAS and no-pending-WAL/journal rules. Only recoverable business
states of the database's own node are allowed; no caller supplies a node identity.
`Store::open_existing` opens one writable pool without bootstrap or a Host,
Owner, listener, route or plugin. weft-ingest's business method reclaims local abandoned
claims in keyset pages of at most 128. The single
`ManagementStore::recover_offline` wrapper uses that pool and one metadata-locked
transaction for external dispatch recovery, retaining primary and rollback errors.
These are separate business transactions, not an atomic transaction over all
weft-ingest and Management work. Failure can leave already committed weft-ingest pages to be
checked on a later explicit attempt; no new intent or dispatch is created.

Local abandoned observation becomes Interrupted; abandoned Publishing returns
to Prepared with the original weft-ingest commands/proofs intact. Explicit commit must
query those original commands. An abandoned dispatch fence becomes Unknown,
with no new send authority. Foreign owners are rejected. After maintenance,
the Store's consuming close is awaited even on failure. A successful close is
followed by the complete ordinary immutable check under the same host gate.
Success has exactly twelve identity echoes plus `ok:true`, `healthy:true`,
`closed:true`, `pending:0`, `recovered:true`, `checked:true`, `read_only:false`.
`checked` is set only after final validation; recovery itself is never described
as read-only. No initialized/empty/drained fields are added to that response.
An observer drop cannot cancel the owned operation. product converter must not signal the
maintenance child on observation timeout or claim success without its reply.

`run` owns the inherited writer and source descriptors through the original
Trove close path: listeners, management/ingest work, Owner, CAS, Store and
logging. The process entry calls `inherit_source_locks` before building Tokio.
The safe `filedescriptor` 0.8.3 API takes each inherited source FD exactly once;
`as_file` duplicates its kernel open file description and flock. Source FDs are
O_RDONLY regular files, with no aliases to either other source FD, writer FD or
request FD. Path probes use O_NOFOLLOW and verify the bound device/inode. An
independent shared probe must be blocked and the inherited description must
retain exclusive authority. A merely shared gate cannot be upgraded into proof.

All source files remain owned during validation and host cleanup. Finite
responses retain them through serialization and stdout flush. Health/drain
requests carry no source FDs because the actual host already owns the gates.
No gate is created, chmodded, replaced, explicitly unlocked or unlinked.
Abandoning an async observer or killing product converter's observing process does not release
the child's locks. Stopping the target permits a separately started legacy
program to acquire them again; these locks are not a permanent retirement mark.

Two host-only typed Connect methods, `trove.host.v1.ProductRuntime/Health`
and `/Drain`, use the existing Rust Connect Unix HTTP/2 transport and protobuf
`Empty` messages. Request/response metadata matches the full product converter identity,
including instance_root, generation and generation_sha256 in all twelve echoed
identity strings. Neither FD field is echoed. Health checks the original listener/Owner failure signal and queries the actual
platform identity. Drain awaits the owned, repeatable Trove close result;
disconnected callers cannot cancel it. A real failure is retained and never
becomes a successful drain ACK. JSON is only the product converter process boundary.

This first slice uses the existing direct runtime and business sockets. It
does not register provider artifacts, select accounts/routes, mount a volume,
convert any old SQL format or publish adoption manifests/Ready records.
Existing mount-cache or mount-dirty directories are rejected because their offline contracts are not
implemented here. General SQLite journal recovery, old-format conversion,
dispatch reconciliation and production/NAS handoff are separate work.

The `product_runtime_contract` and Management `offline_contract` tests
use fresh temporary SQLite databases, CAS and actual subprocesses. They cover DB/WAL/SHM/CAS hashes before/after checks, rejected formats,
identities and pending WAL, actual health/drain, abandoned observers, writer
release, listener startup failure and read-only product schema checks.
A unit contract closes the real SQLx pool to check retained health/close
failure. The original eight adapter contracts retain their behavior assertions
and deadlines; their metadata/request fixtures now create strict v2 generations.
Four additional contracts cover candidate init and exact bindings, real existing
two-level gates, inherited FD rejection, external CAS reads/reopen, observer
process death and startup cleanup. These source changes have not been built or
executed in this slice; historical v1 passes are not v2 acceptance.
The ignored `same_format_switch_uses_real_product_receipts` contract needs
`P22_WORKSPACE` and each of `P22_PREVIOUS_{BUNDLE,RECEIPT,SHA256}` and
`P22_CANDIDATE_{BUNDLE,RECEIPT,SHA256}` from two actual central product builds.
It creates a fresh v2 generation with `init_generation`, preserves the real
observer-death/stop/read-only assertions, and uses two actual v2 product builds.
It never substitutes a fixture receipt or relabels the old v1 switch evidence.

Integration recovery contract sources additionally cover exact finite replies, retained
session/selection bytes, old-format and foreign-owner rejection, unchanged CAS
and existing gates, more than one real weft-ingest recovery page, ordinary Check/run
refusal, and a dropped observer while a real SQLite transaction blocks writes.
They require the centrally combined jobs2/Management2 business APIs and wiring;
this source-only successor has not been built or executed. The earlier
Management1 passes are not acceptance of this format or its maintenance path.

## Explicit macOS mount API

The Mac daemons reopen an existing library with `TroveHost::open_for_mount`.
They prepare its catalog and publish the selected views before `listen` admits
local clients and starts subscription scheduling and automatic credential observation.
Embedded callers using `TroveHost::open` start subscription scheduling at open.
Use `initialize_mount(mount::Config)` once for a new catalog/writeback domain,
or `open_mount(mount::Config)` for strict existing reopen. Both methods perform the real mount and return `mount::Mounted` only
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
`trove`. The optional read peer is supplied explicitly. Without a remote read mapping,
the daemon mounts local versions only.

The same `FileHost`, Owner and CAS are used by management, reads and the mount.
`FileHost::initialize_mount` / `open_mount` compose the shared mount catalog catalog, fixed-version read cache
fixed-version cache, writeback writeback and mount publisher publisher. Product code contains no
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
3. Await `MountHost::close`: native detach or proven process exit, mount publisher,
   retained replies, handles/leases, writeback and fixed-version read cache must really drain.
4. Stop and join the dedicated mount listener.
5. Join ordinary UDS/Management work and run the existing `FileHost::close`, including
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

An ordinary unmount reporting a busy FSKit volume retries for up to five seconds, checking ownership each time. A still-busy owned volume retains the unmount error, keeps HTTP available for native drainage, and continues non-destructive ordinary `/sbin/umount` retries (rechecking exact ownership each time, with no forced unmount) until close drains or ownership clears. If Bootstrap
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
is additional. Startup JSON is printed after Attach and requested View publication,
and includes the two UDS
paths plus `mount_path`, `mount_id` and `mount_session`. SIGINT/SIGTERM during
startup or operation enters the same owned close path. The original `init`
and `run` command contracts remain available on native Unix.

Both mount commands accept repeated `--view VIEW_ITEM_UUID[/PATH]=NAME` selections:

```sh
trove-daemon --data-root /private/path/library --cas-root /private/path/cas mount \
  --workspace-id library --root-item-id ROOT_ITEM_UUID \
  --mount-id MOUNT_UUID --mount-path '/Volumes/Trove Library' \
  --volume-name 'Trove Library' --uid 501 --gid 20 \
  --view 'FIRST_VIEW_ITEM_UUID=rated' \
  --view 'SECOND_VIEW_ITEM_UUID/Stash %2F/data=stash'
```

Each ID identifies an existing `Library::view_store()` (`trove:view`) Metadata Item in the
selected workspace whose record is enabled (`enabled == true`) and carries a publishable
mount specification (`spec.mount.publish == true`). The command opens its exact mount
program on the same Owner and publishes its root through `TroveHost::publish_view`
beneath the attached mount's actual root occurrence. It creates no View definition or
query. Each published child is read-only; ordinary root entries retain their usual
behavior. Mount change detection tracks `mount.mount_plan_digest()` so edits to
app-level `name`, `presentation`, `actions`, or app `query`/random seeds never rebuild
a mount boundary.
An optional visible subdirectory path (composed after any `spec.mount.subroot`) is
resolved through the view's exact `lookup_mount` API. The selected directory becomes
the publication root; its ancestors are omitted from the mount. Missing paths and file
leaves fail explicitly.
Names are NFC-normalized single UTF-8 components, including Chinese. Empty or
whitespace-only names, control characters, path separators, dot components,
reserved publisher names, and names over 255 UTF-8 bytes are rejected. Duplicate
Item UUIDs or normalized names and more than 32 selections fail before host open.
Diagnostics do not echo the supplied View values.

The management store reserves publication and boundary UUIDv7s once for each
mount, root occurrence and `trove:view` Item. Reopening the same mapping reuses its
current boundary, materialized generation and directory identity.
Library input changes remain the shared host's refresh responsibility. A changed
entry name or mount program conflicts with the existing boundary, and an
unfinished candidate fails explicitly. Omitting `--view` preserves ordinary
mount behavior, including already persisted boundaries; it does not remove them.
Selections publish in argument order; completed boundaries remain durable if a
later selection fails.
Startup publication errors, signals and host failures all await normal close,
retaining both the operation and cleanup errors.

### Isolated legacy view migration rehearsal

```sh
trove-daemon views migrate-rehearsal \
  --snapshot /private/path/legacy-views.json \
  --target-root /private/path/empty-rehearsal-dir \
  --workspace rehearsal-workspace
```

`views migrate-rehearsal` exercises `trove_core::library::views::migration_tool`
against an isolated fresh database (strictly refusing non-empty directories, symlinks,
default daily data roots, or any ancestor containing an existing library). It plans,
executes, verifies idempotent replay, reconciles every converted `trove:view` item and
optional recovery map (`--recovery`), cleanly closes the rehearsal host, and prints a
JSON verification report.

### Daily Mac: local library and CAS, remote reads

Both `mount` and `mount-init` accept `--remote-read-config /absolute/path/read.json`.
Supply the two identities explicitly in this private mapping (placeholders
below; use the original values without converting punctuation or generating IDs):

```json
{
  "local_workspace_id": "<existing Item workspace from --workspace-id>",
  "remote_workspace_id": "<NAS PeerScope workspace>",
  "expected_node_id": "<existing NAS node ID>",
  "pair_file": "/absolute/private/path/nas-peer.json"
}
```

The local Item workspace must match `--workspace-id` byte for byte. A mismatch
stops before opening the referenced Pair file, credentials or library. Only the
remote workspace uses PeerScope grammar. The [ordinary Pair file](src/bin/trove-nas-mount/README.md)
must specify that exact remote workspace, an HTTPS origin, a nonempty trusted
PEM and a separate bearer token file. Keep all four files on the Mac and use
absolute paths to regular files. Neither JSON file nor the token may have group
or other permissions (`0400` works).

The daemon validates the mapping, HTTPS origin, trust certificate and token
locally before opening the library. Startup, browsing the six published Views and
reading locally available data need no connection to the NAS. On a remote block
cache miss, Weft checks the peer's identity over the authenticated connection
before requesting bytes. An unreachable peer, denial or identity mismatch
fails that read; local metadata remains available. The mount and daemon share
one read peer, which the daemon closes after the host drains.

For a Mac replica of the NAS Item workspace, add `--sync-metadata` to the
mount command and use the same workspace ID on both sides of the mapping.
The host reserves the configured Pair ID before opening local services and
verifies the NAS node on every connection. It keeps the credentials in the
supplied private files. On a cold replica it waits up to 120 seconds for the
specified root and `trove:view` Items. A warm replica can publish its existing
Views while offline. Committed Item updates reach the existing local View
publisher, and file bytes are read through the block cache on demand.

An independently imported local workspace can use the read mapping
with its own local identity. To replicate subscription metadata and browse
historical members in one View, the history and subscriptions must belong to
the same logical Item workspace. The metadata mode checks this before opening
the library.

To send managed date-view deletions to the NAS, add `management_token_file`
to the synchronized mapping. Supply an absolute path to the separate, owner-only
Management capability for this workspace. The host checks the node identity
before each command. A mapping with only the Library credential grants read
access to remote files. A standalone local mount sends deletions to its local
library. Use `recently-deleted list` and `recently-deleted restore` with the
corresponding library's CLI connection to inspect or restore a deleted member.

After a clean unmount and full host close, keep the same local data root,
SQLite library, mount storage and original mount arguments, including the
workspace, root Item, mount ID and all six existing View selections. For the
existing domain use `mount`; `mount-init` is only for a new domain. Select a
separate private, initially empty CAS directory on a verified local Mac volume.
Do not use a network mount, a symlink to one, or copy the NAS objects. Retain
the local `mount-cache` format and `mount-dirty` ownership; resolve pending
writes or recoveries against their original store before switching. For example,
with the original mount and View arguments already in the shell's positional
parameters:

```sh
trove-daemon --data-root "$MAC_LIBRARY" --cas-root "$MAC_CAS" mount \
  --remote-read-config "$READ_CONFIG" "$@"
```

The file host opens only the CAS supplied for this invocation. On a missing
local object it reads the pinned version through the bounded Mac block cache
and HTTPS peer. A local size conflict, corrupt object, TLS failure or server
error is reported; none triggers an NFS lookup or an insecure retry. Starting
with no local media does not mean zero cached bytes after a read. Listing the
six roots does not establish a remote byte read; an approved, cold non-media
fixture can verify range delivery separately without opening any media.

The Stash importer's `stash-import.json` is a different contract: it records
the canonical CAS path and external mode as well as snapshot, node, workspace
and space epoch. Importer reopen validates the original binding; `adopt` can
only retry that same binding. There is no in-place importer rebind. Leave the
marker intact. The ordinary daemon takes `--cas-root` explicitly and does not
read or migrate that marker. This changes only the daemon's operational CAS;
it does not establish a new import identity or move the old objects. Do not
run importer reopen/audit against an old NFS binding as a startup check. If
the import workflow itself must recognize the new binding, stop: this switch
is not a substitute for a supported migration.

## Prepared mount verification

The daemon unit contracts cover global CAS selection, both mount commands,
multiple View selections, name/UUID validation and stable publication identities.
The macOS `remote_read_tests` validate both commands with local credential files
and a loopback socket that records unexpected connections. The
`mount::tests::offline` contracts use a temporary library to reopen and page
six `trove:view` items (including selected subdirectories), check multi-parent file identity across cutover and exercise
real file-host directory pages during and after a failed cold read. Neither
contract attaches an OS volume or needs media or a NAS.
The external-CAS subprocess contract uses real SQLite/CAS and normal daemon
signal shutdown. The separately ignored `trove:view` contract requires the enabled
production `weftfs` extension and `TROVE_DAEMON_VIEW_RUN_ROOT` pointing at an
existing directory reserved for central native validation. Use a short canonical
path such as `/private/tmp/trove-views` to fit Darwin's Unix socket limit.
It exercises actual daemon publication, OS reads, reopen identity and
publication-failure shutdown.
Run these only through the central build/runtime queue:

```sh
cargo test --locked -p trove-host --bin trove-daemon
cargo test --locked -p trove-host --test daemon_cas_contract -- --test-threads=1
cargo test --locked -p trove-host --test daemon_views_contract -- --ignored --test-threads=1
```

Use the containing workspace's `just storage-check` and `just cached-cargo`
entrypoints for builds. These prepared tests require separate execution evidence;
formatting alone does not establish native runtime acceptance.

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
reply-loss/process-exit acceptance remain part of the existing FileHost acceptance;
the prepared contracts do not claim those results.

## Remote MP4 Remux

`enable_remote_remux(TrustedVideoTools).await` enables the explicit capability
before listeners start and returns its `Arc<RemoteRemux>`. Trusted startup paths
are `worker_executable`, `ffmpeg` and `ffprobe`; they never come from a remote
request. `register_remote_remux(router)` adds Probe, Remux and CancelAndWait to
the existing authenticated router. The local private UDS uses the same adapter.
NAS `run --video-tools-config /private/path/video-tools.json` reads an owner-only
JSON object with those three absolute paths; it can coexist with
`--image-tools-config`. The NAS uses its existing TLS/Bearer boundary, PG Owner,
CAS and ingest. All three methods reject forwarding headers. iOS rejects
producer startup and can use the existing portable remote consumer.

Probe calls the controlled media derivation `start_video_probe`, returning the actual indices
and complete stream facts without weft-ingest submission. Remux requires the exact
source ItemFile, expected producer and one to eight explicitly selected, sorted
indices from a fresh probe. It calls the original media derivation `start` with fixed MP4
stream-copy and publishes through weft-ingest. Completed reuse is accepted only after
the unique target, exact Item metadata, local Ready and whole CAS bytes pass;
Compacting/Compacted are not Ready. The original source and trusted tools/worker
are checked before and after work. Published MIME stays exactly as weft-ingest stored it.

One active operation runs per node. Up to 32 additional requests wait in FIFO
order. The latest terminal receipt is retained.
`RemoteRemuxRun` is a cloneable observer: dropping it or a wait future detaches
without cancellation. Dropping an RPC event stream signals cancellation; the
owned completion still joins media derivation/weft-ingest cleanup. CancelAndWait matches the entire
operation, and unknown/evicted identities return NotFound rather than an ACK.
Close seals admission, signals, then joins startup and actual work before the
host closes ingest/CAS. Repeated waits and close share the retained result.
The original 16 KiB control, 32 KiB frame, two events, 240 second deadline and
32 wire causes remain; oversize errors are rejected, never truncated into a
false completion. Deadline expiry signals cancellation and still drains.


### Paired processing for NAS placements

The NAS publishes the downloaded original in its own CAS and releases its
download and route slots before submitting a remux to the node processing
queue. Two placements can process concurrently, with up to 32 waiting. An
`Mp4StreamCopy` placement first offers the pinned original and selected streams
to the Mac configured in `execution.processing_pair_file`. The file uses the
regular HTTPS Pair format and belongs to the same workspace.

Run `trove-processing-worker --config /private/path/worker.json` on the Mac.
The owner-only JSON file has the following shape.

```json
{
  "workspace_id": "library",
  "nas_pair_file": "/private/trove/nas-pair.json",
  "scratch_root": "/private/trove/processing",
  "listen": "0.0.0.0:8788",
  "tls_cert_file": "/private/trove/mac.pem",
  "tls_key_file": "/private/trove/mac-key.pem",
  "token_file": "/private/trove/processing-token",
  "ffmpeg": "/opt/homebrew/bin/ffmpeg",
  "ffprobe": "/opt/homebrew/bin/ffprobe"
}
```

The NAS Pair on the Mac grants access to Item metadata and CAS Range reads.
The processing Pair on the NAS pins the Mac certificate and uses its processing
bearer token. The Mac admits one render at a time, verifies the original,
runs stream copy and verifies the output. The NAS validates the returned
recipe, length and digest, then publishes the derived Item through its own
durable ingest job. A completed receipt can resume publication after restart.
An occupied or disconnected worker yields to the NAS remux queue. The NAS
allows three seconds for admission and ten seconds between processing frames.
Cancellation releases temporary reads and renders on both nodes.

`remux_contract` contains centrally selected real TLS, fixed media fixture video, weft-ingest,
whole-CAS corruption/reuse, source/tool change and process drainage contracts.
It requires `WEFT_M10_CORPUS`, `WEFT_M10_FFMPEG`, `WEFT_M10_FFPROBE`,
`WEFT_M10_PYTHON`, and `WEFT_M12_DERIVE_EXECUTABLE` pointing to the rebuilt
worker matching the linked media derivation artifact. Its test-owned gates exec the real
programs. Unit lifecycle gates and stream projection assertions are not media
validation. This slice was delivered source-only; compilation and these runtime
contracts require central verification after guarded Host/NAS wiring integration.

## Actual callback-loss contract

The initially source-only ignored `callback_loss::obsolete::desired_content_obsolete_negative_reply_completes_and_recovers_on_same_mount`
contract requires `TROVE_P18_OBSOLETE_CONTRACT=1` and the centrally prepared real
FSKit extension. It holds the first actual Rename Begin of a name-only ordinary
Single File Put before B, then uses Item graph SetFile to change only desired content.
The unchanged Reserved intent/operands must produce the actual DesiredFileChanged
Failed DTO, native Replied and Complete Ok. The same mount must settle the exact
successor with new bytes/path/incarnation, the original FileId, full receipt,
cursor and no temporary/pending work, then close twice and strictly reopen the
same library. This pre-materialization window supersedes Reserved without a
physical reverse. Raw syscall errno is private: the observable boundary is real
successor settlement plus normal drainage; mount publisher permits that rejected path only
after EAGAIN, all replies and unchanged namespace checks. The initial freeze
claimed no compilation or mounted result. Direct errno sampling and physical
reversal remain outside this Reserved-window contract.

Central validation on 2026-09-26 subsequently passed this exact mounted contract
in 3.197643 seconds and Host lib/tests strict Clippy in 5.171149 seconds, with
4,254 source inputs and the native executable/extension unchanged. The real
Failed Conflict delivery completed Replied/Ok, then its exact successor settled
on the same mount; normal double close and strict reopen passed. The first run's
internal-message assertion failure is retained: wire messages are redacted, so
the corrected test keeps the typed code, complete stage/cursor and original
Complete result instead of comparing text. Reserved still provides no physical
reverse or direct errno sample. This adds one distinct contract, bringing the
callback set to ten; it does not complete the mounted failure matrix.

The ignored `mount::tests::callback_loss::actual_extension_exit_drains_sql_accepted_callback_without_a_native_reply`
contract requires `TROVE_P18_EXTENSION_EXIT_CONTRACT=1`, the production signed/enabled
FSKit extension, and no other WeftFS mount. A test-only service decorator retains
the real SQL Begin delivery before any native reply, then verifies the Bootstrap
PID and kernel start identity before injecting SIGKILL into that sole test volume's
extension. This abrupt process fault is not a timeout cleanup policy. The original
owned preparation, ordinary unmount, callback drain,
listener close, and database close must finish before assertions. It checks typed
ReplyLost retention, no Complete/terminal receipt/cursor advance, and the exact
durable stage after a strict library reopen. This is one mounted process-loss
boundary, not the complete SQL/reply/crash matrix or recovery by remounting.

The separate ignored `callback_loss::recovery::original_sql_accepted_operation_recovers_after_actual_extension_exit`
contract starts with that real fault, reopens the same library/domain through
`TroveHost::open_mount`, and follows the existing reverse/supersede protocol. The
original operation must retain its intent, become Reverted, and have no receipt
of its own. Its exact successor must be Applied, with the same receipt retained
in the original operation's `superseded.settled_by`, before the cursor advances.
The contract reads the actual installed directory, rejects both temporary names
and remaining pending publications, then requires normal double close and both
unchanged durable stages on reopen. Library reopen alone is not recovery.

The ignored `callback_loss::terminal::terminal_sql_receipt_survives_actual_extension_exit_and_remount`
uses the same fault/drain owner at the final Rename Begin: real SQL is already
Applied with a full receipt, but the native response and Complete remain held.
The original receipt must survive process loss and reopen without supersession.
After actual remount, the original cursor advances, the real directory inode
matches that receipt, the temporary name is absent, and normal double close plus
another strict reopen retain the exact original stage. This does not prove a
native reply was delivered before the fault.

The ignored `callback_loss::complete_loss::positive_native_reply_before_complete_survives_extension_exit_and_remount`
contract holds the actual positive `Replied` Complete after the original Applied
Begin delivery and full SQL receipt. It uses the production authenticated loopback
TCP service, not UDS. Swift's reply block, native cleanup and Rust retain drain
precede this request. Only the sole Bootstrap/kernel-start-verified extension is
sent SIGKILL; after the real exit failure, the owned test gate releases that same
Complete to B and joins it. The late `Replied` conflicts with the exit-recorded
failed outcome, so Complete must return `Conflict` without a success ACK, while
normal owned close and repeated close retain the host's typed first failure.
Strict same-library reopen and actual remount must retain the original intent and
full receipt without supersession, restore the cursor and directory identity,
leave no temporary/pending work, and close normally twice. Central compilation,
this mounted contract and strict Clippy passed on the published Weft pin. Loss of
an ACK after B has already consumed Complete is covered separately below.

The ignored `callback_loss::complete_ack_loss::consumed_complete_before_success_response_survives_extension_exit_and_remount`
uses a separate response gate: the original Complete must actually return `Ok`
from B before its service response is withheld. The authenticated TCP RPC awaits
that service result before constructing its success response. The real publisher
cursor must already reach the original intent while the response remains held.
After the sole Bootstrap/kernel-start-verified extension receives SIGKILL, the
gate releases and joins that same successful result without resubmitting Complete
or claiming delivery to the dead client. The non-detaching session's ProcessWatch
still reports `Publisher::ReplyLost`, while publisher preparation must succeed;
normal and repeated close retain the typed first cause and any cleanup errors.
Strict same-library reopen, actual remount and another reopen preserve the full
original receipt without supersession, the reached cursor and actual directory
identity, with no temporary/pending work and normal double close. This separate
contract passed central compilation, mounted execution and strict Clippy on the
published Weft pin. It does not claim the dead client received a success ACK.

The ignored `callback_loss::sql_failure::real_sql_failure_replies_negatively_and_preserves_database_cause_through_close`
holds an actual native Begin before SQL in a new test library. It temporarily
renames the staging table through SeaQuery, lets the original callback produce
its real Failed DTO, and restores the table before releasing that DTO. Actual
native `Replied` Complete must be observed, while the generic database error
still fails Complete and remains the exact first cause through owned close.
The original Reserved stage and cursor survive strict reopen. No native process
is signalled and no existing database or production schema is modified.

The ignored `callback_loss::sql_recovery::reserved_intent_recovers_after_real_sql_negative_reply`
reuses that complete negative-reply/close fixture, then mounts the exact same
library through the production entry point. It requires the original Reserved
intent and occurrence to reach Applied without superseding, the full receipt and
actual directory identity to agree, no temporary or pending work, and the cursor
to reach the target. Normal double close and another strict reopen preserve the
complete stage. This recovery test sends no process signal.

The ignored `callback_loss::mixed::recovery` contracts separately retain actual
Parked and Installed SQL Rename deliveries during one SetFile+MoveEdge+SetEdgeName
update. The sole bootstrapped extension is the explicit process-fault target.
After complete owned drainage and ordinary unmount, production remount must
reverse a Parked operation and settle its exact successor, or finish Installed
retirement forward on the same intent. Both cases check actual new CAS bytes,
canonical/native identities, complete receipts, cursor, no pending/temporary
namespace, normal double close and strict reopen. Existing no-fault old-reader
evidence is independent; these tests do not promise a file descriptor survives
abrupt filesystem-process death.

The ignored `callback_loss::obsolete::terminal::materialized_terminal_content_rejection_reverses_and_recovers_on_same_mount`
requires `TROVE_P18_OBSOLETE_TERMINAL_CONTRACT=1`. It lets an ordinary name-only
Single File Put actually materialize, holds its terminal Rename before B, then
changes only desired content through Item graph SetFile. Exact Materialized operands,
real Failed Conflict, native Replied and Complete Ok are required alongside a
directly observed Revert Begin and Applied reply. An existing owned Complete hold
permits checking Reverted, restored old bytes/path/native identity and no temporary
before releasing that actual reverse Complete to B. Its real Ok and exact
Applied successor, new bytes/path/incarnation, stable FileId, full receipt,
cursor, no pending work, normal double close and strict same-library reopen are
all required. Same-path content replacement uses a different production branch
and is excluded from obsolete classification. Central validation passed this
real mounted contract, seven affected existing contracts and strict Clippy with
4,258 source files unchanged. This does not directly sample syscall errno or
complete the remaining Detach and cleanup fault matrix.
