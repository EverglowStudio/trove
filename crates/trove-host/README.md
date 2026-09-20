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
remote/pair headers. No external TCP listener or implicit remote authentication
is added. Same-instance callers use Rust; IPC callers use the existing typed
Connect API and `trove --socket …` CLI.

The platform socket serves existing Item/route/relay controls. File-byte reads
in this stage use the same-instance Rust API below; no HTTP player listener
or filesystem mount is claimed.

`read_file(workspace_id, item_id, offset, length)` fixes app_id to `trove`,
checks Item/Ready and uses the shared verified CAS reader (maximum 256 KiB).
The P12 completion observer wakes the same Owner after SQL and cleanup,
including partial-publication failure and dropped waiters. Notification is
not a commit acknowledgment. Sidecar fields remain P09 observations; JSON
sidecars encountered in a directory are imported as ordinary immutable files.
Names are real provider names or the explicit P17 source entry name.

`close()` stops/drains both listeners, drains P17 executions and ingest, then
closes the shared host and its logging last. The owned shared join survives
an abandoned close observer and returns the same typed errors on repetition.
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
No build/test has run in this candidate worktree. This is a file import/read
product path; FSKit mounts and Finder/TextEdit/IINA remain P13–P16 acceptance.
