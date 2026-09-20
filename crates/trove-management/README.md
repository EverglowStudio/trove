# Trove management

P17's native product crate is `trove-management`; its CLI binary is `trove`.
The typed wire API is `trove_management::api` (package
`trove.management.v1`), generated from
[`management.proto`](../../proto/trove/management/v1/management.proto).
There is no product FFI, management UI, automatic retry or account switching.
The native implementation is Unix-only; non-Unix targets retain the generated
protocol types. All Weft, Connect and UniFFI dependencies use the full published
revision `916d893403775ffab3cea4807b9956ad74de3ac4`. Their internal forks follow
that Weft source. No development path override or second fork checkout is used.

## P18 composition

Create the existing platform services once. Pass the **same database and node**
to every service; the product store borrows the platform pool and does not close
it. Open PostgreSQL using the platform's explicit provisioning/migration path.
`ManagementStore::open` initializes only the ten `trove_management_*` tables
and rejects an existing unsupported or incomplete product layout. It does not
alter Weft's root, Item or body schema.

```rust,ignore
let management_store = trove_management::ManagementStore::open(&platform).await?;
let management = std::sync::Arc::new(trove_management::Management::new(
    management_store,
    platform.clone(), // Arc<weft_storage::Store>
    ingest.clone(),   // Arc<weft_ingest::IngestRuntime>, same DB/CAS/node
    host.clone(),     // Arc<weft_plugin_host::Host>
    Some(routes.clone()), // Arc<weft_core::routes::RouteRuntime>
    logging.clone(),  // Arc<weft_host_logging::Logging>, the one host output
));
management.attach_plugin(already_registered_handle).await?;
```

Alternatively `register(weft_plugin_host::Registration)` uses the existing host
to start or attach an actual plugin process. Registration and attached handles
are bounded to 64. `plugins` and `remove_plugin` operate that host's handles;
registration is an explicit host action after restart.

| Native entry | Contract |
| --- | --- |
| `management.store.mutate(api::Mutation)` | Canonical nonnil UUID identities; create at revision zero, otherwise exact revision. Same command/input returns its original receipt; changed input conflicts. |
| `get`, `lookup_remote`, `list`, `changes` | Fixed account/source/subscription/association records, provider remote-identity lookup and live keyset pages of 1–128 records. |
| `put_credential`, `delete_credential`, `has_credential` | Opaque provider JSON, at most 64 KiB, stored under this node/account. No API returns credential bytes. |
| `submit(api::Submit)` | Atomically freezes the product source/association intent, then explicitly dispatches to real `IngestRuntime::submit`. An interrupted dispatch leaves a replayable intent, not a successful ingest result. |
| `start(api::Start) -> Execution` | Explicit account XOR anonymous plus local/direct/node/pool route. Owns the full operation and route release; dropping an observer does not drop work. |
| `Execution::wait`, `wait`, `job`, `jobs`, `cancel` | Real P12 attempts/states. Each execution has its own cancellation signal, including credential/route waits. A delayed P12 submit is drained and durably withdrawn before cancellation completes; observers share its final result. A wait with no local execution cannot turn a pending job into success. |
| `mappings(api::MappingPage)` | Pages P12's durable target results. Reports only published Item IDs and their primary Entry/parent mapping; additional parents use the existing Item `parents` API. No second publication catalog is populated after download. |
| `resolve_local_source(api::ResolveLocal)` | Calls real `weft.local-import` resolve with an empty target and `{"root":"/absolute/path"}` to persist the plugin's stable target ID. |
| `routes`, `enable_route`, `put_route_pool`, `import_routes` | Real shared route catalog/runtime; direct routing still requires an explicit selection. |
| `log_status`, `set_log_filter` | The existing P07 logger's bounded output/status and dynamic filter. |

Records contain business identities only. The change journal replays typed
business commands through `mutate`; a consumer advances its own change cursor
only after the corresponding receipt. It is an explicit replication API,
not automatic full-database copying. Account context, job state and scan
evidence stay local to this execution database and do not enter that journal.
Sources require a stable provider ID, remote ID and entry name; parent Items
must already exist when ingest publishes below them. Associations require an
existing source/subscription in the same workspace. Their identities and
workspace/provider/remote/linkage fields are immutable; labels and enabled
state use revisioned updates. There is no author/tag/EAV or old-store migration.

Use `rpc::Rpc::new(management, authorizer)` with
`api::ManagementService::register` to compose into the host's existing Connect
router. The mandatory `rpc::Authorizer` callback receives `RequestContext`;
P18 supplies its actual authenticated management authorization. For a private
Unix socket, `rpc::serve_local(management, listener, stop)` consumes a listener
owned by P18 in a private directory; it rejects remote/pair headers. It admits
at most 8 connections with 16 streams each, a 1 MiB request body and bounded
Connect element/message memory. `rpc::connect(path)` returns the real generated
Unix client. There is no additional JSON-over-IPC business protocol.

On shutdown, stop admission at the hosting transport, call
`management.close().await`, and join the transport. Management pauses/drains
its real ingest runtime and joins scans/routes it acquired and every admitted
Then close the
shared plugin host, route runtime/Owner, files and database; close the one
logging owner last. Management does not own those shared services' final close.
Drop signals cancellation; explicit close is required to observe cleanup.
The first finalized worker error survives close and repeated observers with
one `Failure.id`. RPC exposes the ErrorId/code; the P07 output retains actual
typed causes within its existing bounds. Actual SeaORM driver codes are
preserved where available. Current Weft `RouteError` and some `StoreError`
variants discard underlying causes; this product does not invent SQLSTATEs.

## CLI

All commands require `--socket PATH` before the first subcommand. Data is typed
JSON on stdout; diagnostics are on stderr with a nonzero failure exit. RPC/provider
text is never echoed by the CLI. Credentials and subscription import URLs/content
enter via stdin.

```text
trove --socket SOCKET mutate                    # Mutation JSON on stdin
trove --socket SOCKET lookup source PROVIDER REMOTE --workspace WORKSPACE
trove --socket SOCKET list association --subscription UUID --limit 64
trove --socket SOCKET changes --after 0 --limit 64
trove --socket SOCKET credential put ACCOUNT_UUID  # provider context JSON
trove --socket SOCKET resolve-local             # ResolveLocal JSON
trove --socket SOCKET job submit                # Submit JSON
trove --socket SOCKET job start COMMAND_UUID --account ACCOUNT_UUID --direct
trove --socket SOCKET job start COMMAND_UUID --anonymous --local --context-stdin
trove --socket SOCKET job wait COMMAND_UUID
trove --socket SOCKET job cancel COMMAND_UUID
trove --socket SOCKET job mappings COMMAND_UUID --limit 64
trove --socket SOCKET routes import             # RouteImport JSON
trove --socket SOCKET logs filter trove=debug
```

Use `--node ID` or `--pool ID` for a selected proxy route. Local routing is
restricted to anonymous `weft.local-import`; its per-call context contains the
Ctrl-C into the typed cancel call and await cleanup. There is no embedded daemon
or installer in the CLI; P18 owns the host and its startup protocol.

## Prepared validation

The worker ran only direct rustfmt/protobuf syntax/source/manifest checks.
It did not build, run tests, install tools, change a lockfile, create a target,
commit, push, deploy or arrange another review. The central queue must first
resolve the new dependencies/lockfile against the formal Weft pin.

The prepared tests are:

- `storage_contract`: real SQLite reopen, command replay, revision races from
  separate pools, remote uniqueness, bounded pages, rollback and schema rejection.
- `process_contract`: real Connect and CLI processes, a real SDK subprocess,
  ingest/CAS/Item mappings, detached observation, cancellation and one ErrorId;
  two real blocked provider calls retain their route slots while a third queued
  call is cancelled through Connect without releasing either unrelated slot.
  deep pages, duplicate IDs, pinned-only refusal, watermark/tie behavior,
  changed saved identities/filters, double 404 plus complete confirmation,
  paid-offer exclusion, unselected back-number preservation and cancellation;
  a prepared post cancelled before/after first submit, detached cancellation,
  and a dropped commit observer with real pool/metadata transaction barriers.
- The credential preparation unit contract holds the real SQLite pool while
  cancellation must finish without waiting for that connection.
- Under feature `postgres`, the three explicitly ignored PostgreSQL tests require
  a provisioned isolated `TROVE_TEST_DATABASE_URL`: separate-pool revision/head
  winners and commit/close under pool and metadata locks. Fixture entrypoint tests marked
  ignored are child process programs, not acceptance cases; never run all
  ignored tests without an exact test name.

After central lock resolution, select `cargo test -p trove-management --lib --tests`,
the three exact PG cases with `--features postgres -- --ignored --exact`, and the
appropriate native Clippy/format and WASM protocol checks. They are instructions
for the central owner, not evidence that this candidate has passed them.
The selected R1-01/R1-02 fixes preserve public signatures, DTOs, schema and the
formal dependency pin. Their new contracts are prepared source, not runtime
evidence; no second review, build or test was run by this worker.
`CANDIDATE.sha256` uses paths relative to the Trove worktree root and excludes
the checksum file itself.
