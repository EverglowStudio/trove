# Trove NAS role (P19)

`trove-nas` composes the existing PostgreSQL Owner/Store, shared CAS,
ManagedFiles, plugin Host, durable ingest, P17 management, routes and authenticated
TLS Connect/FileHttp services. It contains no provider or download implementation.
The independent `trove-nas-mount` consumer uses the existing TroveHost/FSKit path.

## Configuration and commands

Build the NAS binary with the `trove-host/nas` feature after the separately
delivered `wiring.patch` has been integrated. The host library, its Error, root
manifest, lockfile and pinned Weft revision are not edited by this slice.

Supply a regular owner-only JSON configuration file (at most 32 KiB), with
absolute paths. Unknown fields are rejected. This example contains paths only:

```json
{
  "workspace_id": "media",
  "data_root": "/srv/trove-p19/nas",
  "database_url_file": "/srv/trove-p19/private/database-url",
  "listen": "0.0.0.0:8787",
  "tls_cert_file": "/srv/trove-p19/private/server.pem",
  "tls_key_file": "/srv/trove-p19/private/server-key.pem",
  "token_file": "/srv/trove-p19/private/token",
  "staging_bytes": 17179869184,
  "log_filter": "info",
  "writeback": null,
  "routes": {
    "mihomo_archive": "/srv/trove-p19/artifacts/mihomo-linux-amd64-v1-v1.19.31.gz",
    "controller": "127.0.0.1:19090"
  }
}
```

The parent directory must already exist. `init` requires a nonexistent data root
and a dedicated empty PostgreSQL schema/database provisioned by the operator.
It migrates through `Owner::migrate`, opens the existing shared schema, creates
P17 through `ManagementStore`, then records the PG node identity in `nas.json`.
It does not listen, read TLS/token files or create Mac catalog/writeback schemas.
The database URL must use `postgres://` or `postgresql://`; it is read from the
private file, never from argv or a fallback environment variable.

`workspace_id` fixes the authenticated `PeerService/Identify` scope to this
workspace in the `trove` application. The service shares the actual Owner node
and keeps one generation for the listener lifetime, including when writeback is
disabled. When writeback is enabled its workspace must match; its existing peer
service supplies the same endpoint without registering a second generation.

```sh
trove-nas --config /srv/trove-p19/private/nas.json init
trove-nas --config /srv/trove-p19/private/nas.json run
```

`run` requires the existing private root/lock, current CAS directories, root
identity, valid platform schema and P17 metadata table. It never initializes a
missing P17 schema or adopts a failed partial init. Owner and ingest Store must
have the same identity; it must also match this CAS root. Missing/corrupt state
is an error, not an automatic repair or migration. A partial root is retained
on init failure for inspection; retry uses explicitly provisioned fresh resources.

Token files accept the existing 32–512 character bearer format and one optional
LF/CRLF. Files are opened **read-only**, including mode `0400`; their permissions
and contents are never changed. URL files are limited to 16 KiB; PEM files to
64 KiB. Key, token and URL files must be regular nonsymlink owner-only files.
The certificate may be readable by others. Input/parse errors never echo values.
The role has no plaintext or unauthenticated public listener.

The root owns `cas/`, `staging/`, `logs/`, `routes/`, `management.sock` and
`platform.sock`. PG persistence is outside the root. Keep it on private storage;
the UDS directory is the local management authorization boundary. The same opened
FileStore feeds Owner/ingest and `LanConfig::with_files`, and one TLS listener
owns both OpenRead's ticket registry and its GET/HEAD/Range endpoint.

The initial stdout JSON receipt lists the actual bound address (including a
kernel-assigned port when configured as `0`), both UDS paths and `writeback_enabled`. It follows
successful service initialization and a real P17/PG route query. It contains no
token, certificate, database URL or resource URL. There is no static `/healthz`
success route. Service, logging, route, file-worker and PG change-stream failures
stop the role and are retained for `close`/process exit.

`routes: null` enables the existing route runtime without a proxy engine, useful
for the real local-import contract. It cannot execute a proxy route. The live
V05 path must configure the pinned, verified Linux Mihomo archive and select an
explicit P17 node/pool. There is no implicit host-proxy or direct fallback.

## Existing P17 operations

```sh
trove --socket /srv/trove-p19/nas/management.sock plugin register \
```

Read the [P17 API/CLI contract](../../../../trove-management/README.md) for exact
typed inputs. The Source has the explicitly resolved remote video/directory ID,
workspace and existing P10 mount-root Item as `parent_item_id`. Submit a bounded
`max_file_bytes`; first run one video, not an account-wide crawl. Credentials and
route/account policy remain in P17. Plugin registration is process-local: repeat
it after host restart and explicitly resume/start durable jobs. This role does
not add an unattended scheduler or auto-import.

P12 completes controlled CAS publication before its completion callback wakes
the Owner's formal organization sync using `storage_write`. File hash/size and
local Ready state, not callback arrival, are the publication evidence. Mac cold
reads leave SelectFile disabled and do not pre-download the video into Mac CAS.

## Receive Mac publications

After both new libraries have returned their actual `node_id` from `init`, set
NAS `writeback` to the following object. The workspace and mount ID must match
the Mac mount exactly; use the actual node IDs, not labels or endpoint names.

```json
{
  "workspace_id": "library",
  "mount_id": "22222222-2222-4222-8222-222222222222",
  "expected_nas_node_id": "ACTUAL_NAS_NODE_ID",
  "expected_mac_node_id": "ACTUAL_MAC_NODE_ID",
  "mac_pair_file": "/srv/trove-p19/private/mac-pair.json"
}
```

The reverse Pair file uses the existing Pair shape:

```json
{
  "workspace_id": "library",
  "pairing_id": "mac",
  "base_url": "https://mac.example:8788",
  "trusted_cert_file": "/srv/trove-p19/private/mac-certificate.pem",
  "token_file": "/srv/trove-p19/private/mac-token"
}
```

`run` saves this Pair through the original Owner API and starts its existing
bidirectional P11 synchronization. The authenticated NAS listener also exposes
`trove.writeback.v1.WritebackReceiver/ReceivePublished` and scoped PeerService.
The service accepts one active exact request and one replaceable terminal result.
Other requests receive ResourceExhausted; the same request polls the existing
work. There is no server receipt table. Reopening requires fresh identity probes,
the applied fence and full CAS checks, even for already local historical blobs.

Expected node and service generation are checked before receiving file bytes and
before ACK. Existing P11 reopen may restore metadata synchronization before those
checks. This is **not a metadata zero-traffic identity gate**. The Mac and NAS
nodes, workspace and mount are fixed; another authenticated node is not an
automatic substitute. See the [exact ACK protocol](../p19_writeback/README.md)
and [Mac listener configuration](../trove-nas-mount/README.md).

## Explicit retention target (P25, source preparation)

An omitted or null `retention` installs no retention control service. For a new,
centrally provisioned isolated NAS target, the only additional configuration is:

```json
{
  "retention": {
    "execution_node_id": "ACTUAL_SOURCE_NODE_ID",
    "source_pair_file": "/srv/trove-p25/private/source-pair.json"
  }
}
```

The original Pair JSON above supplies the source HTTPS URL, trust and token.
Its workspace must match the NAS workspace, its pairing ID must differ from an
enabled writeback Pair, and the source must differ from the NAS Owner identity.
The application is always `trove`. Unknown fields, invalid scope components and
relative Pair paths fail before listening. `init` validates the configuration
shape but does not read the Pair or TLS/token files or install a listener.

Setting `retention` explicitly grants the existing NAS LAN bearer control over
this fixed source/target/workspace. LAN TLS configuration and the mandatory
retention Authorizer use the same single private token read, including the
existing optional LF/CRLF convention. The Authorizer requires exactly one valid
Bearer value and compares the token with `subtle`; credentials are not logged.
Existing clients keep their sensitive authorization header. There is no second
token protocol, public Client header setter or independent authentication owner.
Forwarded control and out-of-scope requests are rejected. Pair/FileService access
without this explicit configuration does not install or grant retention control.

`run` saves the reverse Pair through the original Owner. Pair restoration can
start ordinary metadata sync; it is not a zero-traffic source-identity gate.
The existing Receiver checks the actual source identity, scope, generation,
applied fence and complete fixed bytes before persisting Retained. It borrows
the same NAS Management, PG and CAS. An unavailable source or unapplied fence
fails explicitly; it never discovers or substitutes another node.

Services owns a partially opened Pair before `save().await` or later startup
work. All startup validation completes before listeners start. Shutdown uses
the original transport and Management cancellation/join, retaining that Pair
until the original owned work actually ends, then calls its original close.
A LAN grace timeout, lost response or closed Client is not a retention join ACK.
The original typed primary/cleanup errors remain observable on repeated close.
NAS source-side release remains disabled; this capability only receives saves.

`tests/nas_retention_contract.rs` imports these exact binary modules, reuses the
P25 SDK/Host/P12 source and TLS fixtures, and requires `trove-host/nas`. The two
ordinary tests cover configuration and synthetic private-token loading. Each
`nas_pg_*` test needs its **own fresh empty** isolated database from the central
runner's `P19_TEST_DATABASE_URL_FILE`; run each with `--exact --ignored
--test-threads=1`. They exercise absent service, scope/auth rejection, real
PG/CAS receipt and reopen, startup failure after Pair save, exact cancellation,
and original Management drainage after losing a close observer. Keep the
existing 30-second P25 WAIT and all prior NAS/control contract assertions.
No P09 external executable is needed for these new tests: `placement_fixture`
is the existing controlled SDK child entry point, not a fabricated NAS runtime.

This source slice has not been compiled or executed. Central integration must
make the existing `subtle` dependency available to Unix/Linux (it is currently
macOS-only), apply the sparse module wiring, then run its source guard, targeted
contracts and strict checks before producing a new isolated Linux M5 artifact.
It does not establish deployment readiness, real NAS acceptance, remote release,
old-CAS adoption, FSKit behavior, throughput or third-party provider acceptance.

## Ownership and close

Startup runs in an owned task, including partial-resource cleanup. Losing its
observer does not cancel a database, route or disk operation; a returned orphan
host requests close. One independent supervisor owns listener termination and
resource drainage, and repeated close callers observe the same final result.
Dropping a close observer cannot drop the cleanup work.

SIGINT/SIGTERM are installed before startup. Shutdown stops receiver admission,
cancels and awaits any owned receipt transfer, joins all three servers and
management, drains ingest/plugins, then closes Owner,
ManagedFiles, the extra platform pool and logging before releasing the root
lock. Runtime failures are combined with cleanup failures while retaining the
first typed cause. Diagnostics expose safe stage descriptions, not raw causes.
These guarantees require the async runtime to remain alive; panic/forced process
termination does not promise async drainage.

The shared Store/Owner startup failure-close increments are separate integration
dependencies. They await pool/listener drainage and preserve typed primary and
cleanup failures. This slice does not duplicate those shared internals; central
integration must keep those increments and their exact verified dependency pin.

## Central contract

`tests/p19_nas_contract.rs` and its direct support import the exact binary modules,
not a replacement service. Run only against a new empty local PostgreSQL fixture:

```sh
cargo test -p trove-host --features nas --test p19_nas_contract \
  -- --ignored --test-threads=1
```

The coordinator must provide `P19_TEST_DATABASE_URL_FILE` (temporary mode `0600`
file), `WEFT_LOCAL_IMPORT_EXECUTABLE` and `WEFT_LOCAL_IMPORT_ARTIFACT` taken from
the actual P09 build receipt. No default DSN/artifact, silent skip, public account,
existing CAS or live NAS is used. The test leaves PG fixture teardown to its
creator. It intentionally creates and renames a P17 table in that isolated DB to
check strict reopen, then restores only that table name.

