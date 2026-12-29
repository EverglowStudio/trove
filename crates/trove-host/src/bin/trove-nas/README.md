# Trove NAS role

`trove-nas` composes the existing PostgreSQL Owner/Store, shared CAS,
ManagedFiles, plugin Host, durable ingest, Management management, routes and authenticated
TLS Connect/FileHttp services. It contains no provider or download implementation.
The independent `trove-nas-mount` consumer uses the existing TroveHost/FSKit path.

The [NAS deployment](../../../deploy/nas/README.md) uses an isolated PostgreSQL
database and an independently identified volume for CAS and ingest staging.

## Configuration and commands

Build `trove-nas` with the `trove-host/nas` feature.

Supply a regular owner-only JSON configuration file (at most 32 KiB), with
absolute paths. Unknown fields are rejected. This example contains paths only:

```json
{
  "workspace_id": "media",
  "data_root": "/srv/trove-p19/nas",
  "database_url_file": "/srv/trove-p19/private/database-url",
  "listen": "0.0.0.0:8787",
  "health_listen": "127.0.0.1:8788",
  "volume": {"id": "c37ab3ad-f818-406e-aaf5-50a178332daa"},
  "plugins_file": "/srv/trove-p19/private/plugins.json",
  "tls_cert_file": "/srv/trove-p19/private/server.pem",
  "tls_key_file": "/srv/trove-p19/private/server-key.pem",
  "token_file": "/srv/trove-p19/private/token",
  "management_token_file": null,
  "provider_capacity": {"global": 12, "per_provider": 4},
  "staging_bytes": 17179869184,
  "log_filter": "info",
  "subscription_pull": null,
  "writeback": null,
  "routes": {
    "mihomo_archive": "/srv/trove-p19/artifacts/mihomo-linux-amd64-v1-v1.19.31.gz",
    "controller": "127.0.0.1:19090"
  }
}
```

The optional `subscription_pull` object supplies `mac_node_id`, `mac_pair_file`
and `token_file`. The fixed HTTPS peer file uses this NAS workspace and the
Mac FileService certificate and bearer. Give the worker a separate mode-0600
token distinct from the NAS Library and Management tokens. The receiver is
served on the authenticated LAN listener.

The data root parent must contain `.trove-volume-id` with the configured volume UUID. `init` requires a nonexistent data root
and a dedicated empty PostgreSQL schema/database provisioned by the operator.
It migrates through `Owner::migrate`, opens the existing shared schema, creates
Management through `ManagementStore`, then records the PG node identity in `nas.json`.
It does not listen, read TLS/token files or create Mac catalog/writeback schemas.
The database URL must use `postgres://` or `postgresql://`; it is read from the
private file, never from argv or a fallback environment variable.

`workspace_id` fixes the authenticated `PeerService/Identify` scope to this
workspace in the `trove` application. The service shares the actual Owner node
and keeps one generation for the listener lifetime, including when writeback is
disabled. When writeback is enabled its workspace must match; its existing peer
service supplies the same endpoint without registering a second generation.

An account receiver can configure `private_pull_sources` in its role JSON.
Each entry specifies `source_node`, an HTTPS `base_url`, `trusted_cert_file`
and `token_file` for that issuer's account endpoint. Use the issuer's dedicated
transport token. The role reads these files at startup. During a pull the
receiver selects the connection by the admitted source Owner, verifies its
identity and workspace, then presents the grant for the account.

```sh
trove-nas --config /srv/trove-p19/private/nas.json init
trove-nas --config /srv/trove-p19/private/nas.json run
```

The running owner accepts rollout commands only through its private `platform.sock`.
Use `trove-nas --config PATH rollout drain-begin TIMEOUT_MS` with 1 to 900000 ms
as the interval for detecting a lost owner. The JSON result contains `token`,
`remaining_ms`, `active`, `queued`, `routes` and `ready`. A maintenance owner
can keep admission paused for as long as needed by calling
`rollout drain-status --renew TOKEN` before each expiry. Check for `renewed: true`
and the same token. Each acknowledgement resets the original interval.
`rollout drain-status TOKEN` only observes. Use `rollout drain-resume TOKEN`
to release immediately when finished. Expiry releases the drain and invalidates
the token. A sealed or demoted owner cannot renew it. Host prepare and demote
commands retain their separate per-call deadlines.

With the container restart policy disabled, `rollout drain-seal TOKEN` rechecks
the token and idle state, then signals the owner's normal shutdown path on success.
Check the actual container exit before replacement, even if the reply was lost.

To stage an executor, extract `/usr/local/bin/trove-nas` from the candidate NAS
image. Under the directory containing `plugins_file`, place it at
`executors/<sha256>/trove-nas` using its lowercase SHA-256 digest. The NAS user
must own `executors` (0700), the digest directory (0500) and its sole file (0500).
Symlinks are rejected. Activation and restart use the same verifier.

Use `rollout executor-activate SHA256` to activate a staged version and
`rollout executor-status` to inspect leases and retirement blockers. Switch new
jobs with `rollout executor-select SHA256` or `rollout executor-select builtin`.
Only remove a staged version after `rollout executor-retire SHA256` returns its
digest in `retired`.

`run` requires the existing private root/lock, current CAS directories, root
identity, valid platform schema and Management metadata table. It never initializes a
missing Management schema or adopts a failed partial init. Owner and ingest Store must
have the same identity; it must also match this CAS root. Missing/corrupt state
is an error, not an automatic repair or migration. A partial root is retained
on init failure for inspection; retry uses explicitly provisioned fresh resources.

Token files accept the existing 32–512 character bearer format and one optional
LF/CRLF. Files are opened **read-only**, including mode `0400`; their permissions
and contents are never changed. URL files are limited to 16 KiB; PEM files to
64 KiB. Key, token and URL files must be regular nonsymlink owner-only files.
The certificate may be readable by others. Input/parse errors never echo values.
The role has no plaintext or unauthenticated public listener.

## Optional account pull issuer

A source Owner can serve receivers on a separate HTTPS port. Add the following
field to the source role JSON, using the public grant IDs returned by local
account grant issuance for the intended receivers.

```json
{
  "account_pull_issuer": {
    "listen": "0.0.0.0:8789",
    "token_file": "/srv/trove-p19/private/account-pull-issuer-token",
    "grant_ids": ["048198b2-af2a-45e1-a095-c2ee473f7aa7"]
  }
}
```

Use the existing TLS certificate and key, an available port and a separate
owner-only token file under an absolute path. In a container, mount the token
read-only and publish the issuer port to the intended receivers. The token
uses the Library bearer grammar. Startup checks its value against the configured
Library, Management and subscription pull worker tokens.

Point the receiver at this HTTPS origin using a name covered by the certificate.
Its issuer bearer authorizes `PeerService/Identify` for the source's
`trove` application and `workspace_id`. For `PrivatePage` and `PrivateAck`
it must also present the listed grant's normal account capability. Each page
and acknowledgment uses the source database's current grant, scope, resource
and binding checks. Acknowledgment updates the issuing Owner's progress for
that receiver. An empty `grant_ids` array disables credential pulls.

### Delegated inventory reads

The same listener serves a read-only inventory page for one account and
collection. Issue a capability through the NAS management socket and save its
reply to an owner-only file.

```sh
umask 077
set -C
trove --socket "$nas_management_socket" account-inventory --stdin > "$credential_file" <<EOF
{"command_id":"$command_id","action":{"kind":"grant_read","account_id":"$account_id","collection":"subscriptions"}}
EOF
trove account-inventory-read --issuer "$issuer_url" --issuer-token-file "$issuer_token_file" \
  --issuer-cert-file "$issuer_cert_file" --credential-file "$credential_file" --limit 32
```

The caller supplies the issuer transport token and the account capability.
The page's `next` cursor goes to the next call as `--after`. Each page checks
the issuing NAS, account, collection and current authorization. Issuing
another capability for the same account and collection rotates the token.
Send `revoke_read` with a fresh command ID through the same local socket to
end access.

Use the existing `trove-nas --config <path> run` command. Restart to change the
configured IDs or ingress token. A grant revocation takes effect on the next
account request. To restore the original listeners, stop the role normally,
remove `account_pull_issuer` (or set it to `null`), and run it again against the
same role root and PostgreSQL database.

## Optional remote management

Set `management_token_file` to a separate absolute owner-only file path to
register the existing `trove.management.v1.ManagementService` on this same TLS
listener. Omission or `null` leaves that service unregistered remotely. The
private `management.sock` remains available through its existing OS boundary.

The management file uses the same 32–512 bearer-token character grammar and
optional single LF/CRLF as the Library token file. It must contain a different
token, including when different paths refer to the same contents. Startup reads
it through the existing bounded, read-only secret reader and validates it against
the same Library token load used by TLS, AccountPrivate and optional controls,
before opening the root or database. Invalid, missing or nonprivate configured
files fail startup. `init` does not read this optional secret. The token is held
only in the authorization closure for the listener lifetime; changing the file
requires closing and reopening the NAS host.

Every remote Management call requires both the existing Library `Authorization:
Bearer …` header and exactly one `x-trove-management` header containing the raw
management token, without a `Bearer` prefix. Comparison is constant-time for
equal-length inputs. Missing, wrong, duplicated or joined management metadata
returns `PermissionDenied`. An absent/incorrect Library bearer still returns
`Unauthenticated` at the shared TLS boundary. Library-only clients and saved
Pairs do not acquire management permission; `x-weft-remote` and `x-weft-pair`
forwarding remain forbidden even with a valid management proof.

Native callers reuse the direct NAS `Client::connection()` transport and clone
its `ClientConfig` for `ManagementServiceClient`. Add only to that cloned config
a validated `HeaderValue` marked sensitive, using
`with_default_header("x-trove-management", value)`. Preserve the existing TLS
trust, Library bearer and forwarding restrictions. Never place the management
token in Pair records, business DTOs, endpoint receipts, errors or logs. It is
an operator-granted capability for the node's remotely available Management
methods, with all current account and route checks retained. Local administrator
methods, including account-private grant administration and browser-watch
configuration, remain restricted to the private UDS. AccountPrivate still requires
its own durable account grant; retention, execution, preview and remux keep their
existing authorization. This entry point adds no workspace ACL or browser CORS
permission, extension token handoff or FFI token handoff.

## Runtime endpoints

The root owns `cas/`, `staging/`, `logs/`, `routes/`, `management.sock` and
`platform.sock`. PG persistence is outside the root. Keep it on private storage;
the UDS directory is the local management authorization boundary. The same opened
FileStore feeds Owner/ingest and `LanConfig::with_files`, and one TLS listener
owns both OpenRead's ticket registry and its GET/HEAD/Range endpoint.

The initial stdout JSON receipt lists the actual bound address (including a
kernel-assigned port when configured as `0`), both UDS paths and `writeback_enabled`. It follows
successful service initialization and a real Management/PG route query. It contains no
token, certificate, database URL or resource URL. The separate loopback-only
`GET /healthz` returns 200 while the PG query succeeds, the scheduler is running,
and the identified CAS and staging directories accept a write with at least 500 GiB
available. Failed checks return 503. Service, logging, route, file-worker and PG change-stream failures
stop the role and are retained for `close`/process exit.

`routes: null` enables the existing route runtime without a proxy engine, useful
for the real local-import contract. It cannot execute a proxy route. A live
proxied provider path must configure the pinned, verified Linux Mihomo archive and select an
explicit Management node/pool. There is no implicit host-proxy or direct fallback.

## Existing Management operations

After startup, use the existing `trove --socket …` CLI to register the centrally
built provider artifact, mutate account/source records, put credentials,
import the subscription and select the route for each job. For example:

```sh
trove --socket /srv/trove-p19/nas/management.sock plugin register \
  trove.provider "$PROVIDER_ARTIFACT" /srv/trove-p19/artifacts/trove-provider
```

Read the [Management API/CLI contract](../../../../trove-management/README.md) for exact
typed inputs. The Source has the explicitly resolved remote video/directory ID,
workspace and existing Item graph mount-root Item as `parent_item_id`. Submit a bounded
`max_file_bytes`; first run one video, not an account-wide crawl. Credentials and
route/account policy remain in Management. On each start, the host restores the
private plugin manifest before starting the scheduler or admitting remote clients. The node scheduler submits enabled
subscription occurrences and preserves user pauses. Paired processing setup
is documented in the [host README](../../../README.md#paired-processing-for-nas-placements).

weft-ingest completes controlled CAS publication before its completion callback wakes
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
bidirectional metadata synchronization. The authenticated NAS listener also exposes
`trove.writeback.v1.WritebackReceiver/ReceivePublished` and scoped PeerService.
The service accepts one active exact request and one replaceable terminal result.
Other requests receive ResourceExhausted; the same request polls the existing
work. There is no server receipt table. Reopening requires fresh identity probes,
the applied fence and full CAS checks, even for already local historical blobs.

Expected node and service generation are checked before receiving file bytes and
before ACK. Existing metadata synchronization reopen may restore metadata synchronization before those
checks. This is **not a metadata zero-traffic identity gate**. The Mac and NAS
nodes, workspace and mount are fixed; another authenticated node is not an
automatic substitute. See the [exact ACK protocol](../writeback/README.md)
and [Mac listener configuration](../trove-nas-mount/README.md).

## Explicit retention target (retention, source preparation)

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
retention SDK/Host/weft-ingest source and TLS fixtures, and requires `trove-host/nas`. The two
ordinary tests cover configuration and synthetic private-token loading. Each
`nas_pg_*` test needs its **own fresh empty** isolated database from the central
runner's `TROVE_TEST_DATABASE_URL_FILE`; run each with `--exact --ignored
--test-threads=1`. They exercise absent service, scope/auth rejection, real
PG/CAS receipt and reopen, startup failure after Pair save, exact cancellation,
and original Management drainage after losing a close observer. Keep the
existing 30-second retention WAIT and all prior NAS/control contract assertions.
No local-import provider external executable is needed for these new tests: `placement_fixture`
is the existing controlled SDK child entry point, not a fabricated NAS runtime.

This source slice has not been compiled or executed. Central integration must
make the existing `subtle` dependency available to Unix/Linux (it is currently
macOS-only), apply the sparse module wiring, then run its source guard, targeted
contracts and strict checks before producing a new isolated Linux artifact.
It does not establish deployment readiness, real NAS acceptance, remote release,
old-CAS adoption, FSKit behavior, throughput or third-party provider acceptance.

## Ownership and close

Startup runs in an owned task, including partial-resource cleanup. Losing its
observer does not cancel a database, route or disk operation; a returned orphan
host requests close. One independent supervisor owns listener termination and
resource drainage, and repeated close callers observe the same final result.
Dropping a close observer cannot drop the cleanup work.

That same supervisor exports shared diagnostics through Management's existing
logging dispatch every 60 seconds, starting after the first full interval, with
Tokio `MissedTickBehavior::Skip`. Status queries can request an immediate export;
they do not create a timer. Active file-task phases and wait reasons follow the
current host filter and bounded logging queue. These process-wide observations
are not durable receipts. The supervision wait and timer end before cleanup;
after resource drainage, close exports a final snapshot before draining logging.

SIGINT/SIGTERM are installed before startup. Shutdown stops receiver admission,
cancels and awaits any owned receipt transfer, joins every configured listener and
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

`tests/nas_host_contract.rs` and its direct support import the exact binary modules,
not a replacement service. Run only against a new empty local PostgreSQL fixture:

```sh
cargo test -p trove-host --features nas --test nas_host_contract \
  -- --ignored --exact pg_nas_publishes_over_authenticated_tls_into_a_cold_sqlite_client_and_recovers
```

The coordinator must provide `TROVE_TEST_DATABASE_URL_FILE` (temporary mode `0600`
file), `WEFT_LOCAL_IMPORT_EXECUTABLE` and `WEFT_LOCAL_IMPORT_ARTIFACT` taken from
the actual local-import provider build receipt. No default DSN/artifact, silent skip, public account,
existing CAS or live NAS is used. The test leaves PG fixture teardown to its
creator. It intentionally creates and renames a Management table in that isolated DB to
check strict reopen, then restores only that table name.

On macOS the same target has a separate
`date_history::a_frozen_file_and_new_ingest_share_one_saved_date_view_on_a_cold_mac`
case. Give each case its own disposable PostgreSQL database. For the date case,
build the `metadata_import` binary and its test executable in `tools/trove-bench`,
and the `process_contract` test executable in `trove-management`. Set
`TROVE_TEST_IMPORT_BINARY`, `TROVE_TEST_IMPORT_FIXTURE` and
`TROVE_TEST_MANAGEMENT_PLUGIN` to their respective absolute paths. Cargo reports
the test executables with `cargo test --no-run --message-format=json`.
Run the case by exact name with `--ignored --nocapture`. It imports a frozen
source, runs a local import and an ordinary gated subscription on the NAS, and
reads two subscription files through the same replicated date view while the
third target remains open. The Finder observation uses the signed mount separately.

The contract prepares real private TLS material, starts the product executable
for init and SIGTERM, exercises Management UDS and a real local-import provider child publishing bytes to
PG/CAS, pairs a SQLite TroveHost over TLS, checks newly synchronized exact
hash/size and Ready/Missing distinction, OpenRead/Range and partial fixed-version read cache
reads/seeks, and reopens both roles with restored Pair. It also prepares dropped
startup/close observer and retained worker-failure checks. It does **not** prove
actual FSKit mount, IINA playback, live provider credentials, NAS route egress or
performance. The second slice's independent `writeback_contract` covers
direct writeback/FileHost and real PG/metadata synchronization/TLS/CAS-to-ACK composition; its exact fixture
requirements and unexecuted boundaries are in the protocol README.

`tests/nas_management_auth_contract.rs` and its independent support import the
same NAS modules. The ordinary contracts cover the private optional file and
exact metadata boundary. The ignored contract requires only a new empty isolated
`TROVE_TEST_DATABASE_URL_FILE`; it starts the actual PG/CAS NAS host and TLS/Connect
listener, uses a real SQLite Library Pair, rejects unauthorized reads/mutations,
accepts explicit management, compares the same durable receipt through UDS, and
verifies disabled registration after reopen and normal close. A valid management
proof still cannot grant local administrator or AccountPrivate access. It does
not require a provider executable or run capture, ingest or UI work. Run the
targeted contracts centrally; source integration alone does not establish their
execution result:

```sh
cargo test --locked -p trove-host --features nas --test nas_management_auth_contract
cargo test --locked -p trove-host --features nas --test nas_management_auth_contract \
  real_nas_tls_keeps_library_pair_and_management_authority_separate \
  -- --exact --ignored --test-threads=1
```

### Serving a shared external CAS object library

Keep the NAS database and role state on local storage. Initialize the role
once in its own PostgreSQL database and data root. A SQLite backup on the SSD
remains a SQLite backup. A client with an existing local Item version can ask
the authenticated FileService for the bytes without syncing Items to PostgreSQL.

Configure two read-only bind mounts under the initialized role root:

| Host directory | Role directory |
| --- | --- |
| The authoritative external CAS objects | `cas/objects` |
| The manifests admitted for this library | `cas/manifests` |

Leave locks, staging and progress in the role's private writable root. Restrict
the listener to the intended LAN address. Give it its own certificate and
bearer; keep PostgreSQL off host ports. The FileService bearer is not a per-object
ACL. Admit only the exact hashes and sizes referenced by the chosen library.

Both stores address bodies by whole-file BLAKE3. A verified Weft body can be
published by a no-replace hard link on the same filesystem. If another inode
already occupies the name, verify its contents, not just its size. A bare
external CAS object also needs a verified `WEFTFL02` chunk manifest. Preparing
one version does not prepare the rest of a disk. Retain the sources until the
authoritative names have been verified. Neither reader may unlink shared bodies
based on its own database alone.

The [Mac daily mount](../../../README.md#daily-mac-local-library-and-cas-remote-reads)
keeps its local library and Views. Use a local CAS for local work and measure
a real 206 range with a matching chunk digest and an initially absent Mac cache
block. A directory listing or an NFS read does not prove the remote byte path.
