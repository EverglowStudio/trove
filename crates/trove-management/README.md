# Trove management

Management's native product crate is `trove-management`; its CLI binary is `trove`.
The typed wire API is `trove_management::api` (package
`trove.management.v1`), generated from
[`management.proto`](../../proto/trove/management/v1/management.proto).
There is no product FFI or management UI. Unknown credential writes are never
automatically replayed, and account selection is explicit.
The native implementation is Unix-only; non-Unix targets retain the generated
protocol types. Weft, Connect and UniFFI dependencies use the repository's fixed
Weft source; central assembly owns the pin and lockfile.

## Local RSS calendar administration

Run `trove --socket /path/to/management.sock media-feed --stdin` on the NAS.
Send one JSON object per invocation through private stdin (16 KiB maximum).
Remote management credentials and forwarded requests cannot grant this access.

```json
{"action":"preview","workspace_id":"library","title":"Series","url":"https://feed.example/rss"}
```

Preview validates locally and returns the origin and proposed scope. Use a
public series title suitable for the synced Catalog and a stable HTTPS URL
without credentials, query or fragment. Keep the URL path private. Change
`preview` to `approve` to create a manual feed and allow individual requests
across all episodes. Save the returned subscription UUID. Approval performs no
fetch, schedules no polls and rejects existing local approvals.

```json
{"action":"refresh","workspace_id":"library","subscription":"SUBSCRIPTION_UUID"}
```

Refresh reads the authorized calendar only. A separate paired request is
required to import an episode. With the same UUID use `disable` to revoke
individual imports or `enable` to grant them explicitly. These actions leave
the selection rules and automatic schedule intact. Automatic feeds reject
manual calendar administration.

## Remote Management CLI

Use the NAS HTTPS endpoint and two distinct token files owned by the invoking
user with mode `0600`. Each file contains its raw token and may end in one LF
or CRLF. The CLI reads the opened regular file and rejects symbolic links.

```sh
trove --remote https://nas.example:8787 \
  --library-token-file /private/library-token \
  --management-token-file /private/management-token \
  --trusted-cert-file /private/nas-ca.pem job list
```

The client verifies the certificate chain and the endpoint name. Supplying a
PEM selects its trust roots. Omitting the option uses Weft's bundled public CA
roots. Management subcommands keep their usual stdin, JSON output and exit
status. Catalog, native browser sign-in, browser-watch configuration and private
account grants require the appropriate local `--socket`.

### Digest, log queries and subscription operations

Each example below supplies the command following the connection options.
`status-digest` accepts `--after-subscription`, `--after-account` and `--limit`.
Use the separate next cursors in the response to page through each collection.

```text
logs query --since-ms 1700000000000 --until-ms 1700003599999 --level warn --provider-id example --limit 32
logs tail --job-id JOB_UUID --after CURSOR
subscription ensure --workspace WORKSPACE --command-id COMMAND_UUID < draft.json
subscription get ITEM_UUID --workspace WORKSPACE
subscription update ITEM_UUID --workspace WORKSPACE --command-id COMMAND_UUID < config.json
subscription list --workspace WORKSPACE --limit 32
subscription seed ITEM_UUID --workspace WORKSPACE < seed.json
subscription backfill ITEM_UUID --workspace WORKSPACE < window.json
subscription run-now ITEM_UUID --workspace WORKSPACE --command-id COMMAND_UUID --expected-revision REVISION
subscription runs ITEM_UUID --workspace WORKSPACE --limit 32
```

Log filters combine exact level, provider, subscription and job IDs with inclusive
millisecond time bounds. Pass the page's `next` to `logs query --after`, or a
record's `cursor` to `logs tail --after`. Without a cursor the tail starts at
the current end. Each delivered log record is one JSON line.

Ensure and update read the original UTF-8 Catalog draft or config JSON from
stdin, limited to 16 KiB. Get and list return the typed subscription entry
with base64 `draftJson` and the node-local runtime state. List and runs accept
an exclusive `--after` cursor. Reuse the original command ID for a retry.

After an ordinary run fails with `Unimplemented`, use `run-now` with a fresh
command ID and the current revision to check a replacement plugin before the
next scheduled run. The subscription must be enabled and the latest settled
run's binding must verify a different artifact for the same source and
subscription. Automatic scheduling, network backoff, HTTP 429 and explicit
`Retry-After` delays still apply.

Window stdin uses `windowId`, base64 `after` and `through`, optional `dryRun`
and `expectedRevision` (zero creates a window). Seed stdin uses base64
`checkpoint` and string arrays `retryKeys` and `skipKeys`. Each applies to the
workspace and item on the command line. Supply provider-specific cursor bytes in
the provider's accepted encoding. The server accepts seeds for disabled,
drained subscriptions before their first run.

## Explicit plugin environment

`PluginRegistration.env` is a string map copied to the existing Host
`Executable.env`. An omitted map is empty; the Host still clears the parent
environment, removes its inherited-descriptor locator and sets its own socket
and protocol entries. Registration, removal and close retain their existing
owners and budgets. Empty keys, keys containing `=` or NUL, and values containing
NUL return `InvalidArgument` without exposing the input value.

`trove --socket PATH plugin register ID ARTIFACT EXECUTABLE --env-stdin` reads
one JSON string map from private stdin, bounded at 65536 bytes. Environment
values are never command-line arguments or included in the returned Plugin DTO.
Providers that require an explicit local scratch parent receive it through
plugin environment registration; the provider owns its exclusive temporary
directory. The existing private `Start.context_json` retains its account merge
and complete-context limits. No provider path, parent-environment inheritance
or launcher is inferred.

## Background quality upgrades

A provider that declares `quality_upgrade` can publish a readable image first
and verify a higher-quality representation later. The host records direct
`resized` bindings on publication. A paged inventory also finds older direct
downloads by exact receipt or operator-supplied provenance. Archive imports,
unidentified files and excluded members never authorize a purchase. Ordinary
checks and history checkpoints remain independent of the upgrade queue.

The scheduler reads `quality-backfill.json` beside the host's `cas` directory
when the owner epoch starts. With no file, no background upgrades run. Start
with this local inventory policy, replacing the example identifiers.

```json
{
  "mode": "preview",
  "workspace": "library",
  "execution_node_id": "local-node",
  "provider": "trove.fixture"
}
```

Preview performs no provider calls or queue edits. An optional `evidence`
field names an absolute path to a private JSON Lines file. Each row supplies
`provider`, raw `work_key` and `member_key`, lowercase `blake3`, and an
`origin` of `direct` or `archive`. Optional `source_url` and `revision` must
be public. Archive evidence takes precedence for a matching live binding.
Check `quality-status.json` beside the policy. It reports the last inventory,
whether that pass is partial, queue counts and the account pause deadline.
The pending count is a subset of unfinished entries.

For an initial verification, set `mode` to `single` and add
`"single_request": {"request_id": "<new UUID>", "expires_at_ms": <deadline>}`.
Use the same account and route settings as continuous mode. Remove any
`allowance_check`. This mode prioritizes up to 32 exact direct-evidence lookups,
then scans the catalog without moving the continuous cursor. The provider can
receive **at most one** upgrade Describe for this request. Before dispatch, the
owner durably creates a private, non-replaceable receipt on the shared volume.
Keep it across restarts and handoffs. A spent request can only resume publishing
the same staged bytes. Check `single_consumed`, the task outcome, provider
reservations and the published bytes independently. Consumption alone does not
establish a successful transfer or a charge. Never issue another request to
retry an ambiguous one.

To limit a new request to an existing queue entry, set the top-level
`single_task_id` to its exact `ext:quality-task:` ID (64 lowercase hex digits
after the prefix). This disables scanning and seeding. Missing, deferred or
ineligible entries never select a different page. After an explicit
`source_unavailable` result, check the actual provider ledger and the old
binding. Only if the original body was never dispatched may the operator
atomically supply a new request ID and deadline for a different task in the
same scope. A running owner accepts this change without a handoff. A successful,
pending or ambiguous trial is never an authorization to continue. Preserve all
previous receipts and reservations.

After verification, remove `single_request` and `single_task_id` and select `continuous`. For
either active mode, add an enabled account UUID
as `account_ref`, and set `route` to `"direct"`, `{"node":"id"}` or
`{"pool":"id"}`. A provider can require an additional independently authorized
`quota_account_ref` under the same provider. The host injects both sessions
only into this operation. Ordinary contexts cannot set `quality_account` or
`quality_upgrade`. Configure any required persistent plugin directory through
the explicit plugin environment. Restart the owner to apply policy changes.

One page at a time occupies the account. The provider decides eligibility and
cost before requesting the source. The host verifies the streamed bytes,
stages the file and commits the preferred binding against the observed Catalog
version. Matching bytes retain the existing File. The former bytes remain
available after a switch. A staged publication resumes without downloading.
An uncertain dispatch stays isolated for reconciliation across restarts.

## File task progress

`Management::progress(command_id)` and `Management::watch_progress(command_id)`
return the typed `api::JobProgress` projection. An admitted `Execution` also
provides `progress() -> JobProgressStream`; `latest()` reads its current snapshot
and `message().await` observes coalesced updates. The same authorized Connect
service exposes `GetJobProgress(JobKey)` and server-streaming
`WatchJobProgress(JobKey)`. This observes ordinary file jobs, including captured
files. External operations and media derivations have their own execution owners.

Each stream binds to one execution, emits its current value and ends after one
terminal value. Connect rechecks Management authority before delivering each
frame, including the first. Revocation ends the stream with the authorization
error on the next update and leaves the job running.
Readers see the latest watch update at their own pace. Dropping
a reader detaches that observer. The bounded execution registry owns live state.
After restart the Connect projection reports `Unobserved` with the durable job
state. Native callers can use `JobProgressStream::message_with_transfer` to
receive the same delivery together with job-wide byte and target counters.
Management restores those counters from the same SQL revision as the job,
including after compaction. `watch_workspace_progress` checks the command's
original workspace before returning the stream.

The exact original namespace, command, execution node, attempt, target key and
provider invocation are carried separately. `TaskStage` gives phase, unit,
completed, optional total, unknown/exact/estimated total kind, running/finished/
reused state and stage instance. Provider counters never include writer
`received_bytes`. Provider lease `finished`, weft-ingest `Succeeded` and durable
`Completed` are independent facts. Product `Succeeded` requires the original
weft-ingest wait, RoutePermit release and owned completion; cancellation stays
`Draining` through cleanup. Failure retains the original error ID and typed
cause, including distinct observation and cleanup errors.

```text
trove --socket <private-management.sock> job observe <command-id>
```

This explicit observer writes typed stage/counter lines to stderr and, after
stream completion, consumes the terminal `JobProgress.result`: the unchanged
Job or Connect error code plus original error ID, projected directly from that
stream's original owned completion. It never looks up a later execution by
command ID to decide this result. The final Job JSON and failure exit semantics
are unchanged. `Unobserved` without a result instead queries `GetJob`
and makes no outer success claim. Ctrl-C stops observation only; use the existing
`job cancel` to cancel and join the work. `job start`/`job wait` keep their existing
stdout and error semantics. A percentage is shown only for a known, nonzero,
consistent stage denominator; estimates remain labelled, reused stages do not
replay a percentage, and no weighted overall percentage is invented.

## Account-private credentials

Management consumes the same-database Weft account-private projection as its
sole credential authority. The fixed scope is `trove/accounts`, keyed by the
logical Account UUID with immutable provider/remote identity; its resource is
`credentials`. The old Management credential payload table is removed, with no
dual write or compatibility migration. Each device explicitly admits the same
Account identity; label/enabled remain local. Network synchronization never
creates Management Accounts. An unknown Account/scope is `NotFound`; an existing
initialized scope without material is `Missing` at revision zero.

Account-backed execution requires `Ready`. `Conflict`, `Deleted`, `Bootstrapping`
and `Missing` remain typed refusals. Browser refresh may initialize Missing or
update Ready, but cannot resolve a conflict or restore deleted material. Use
explicit `credential resolve` for Conflict and `credential restore` for Deleted.
Put/Resolve/Restore/Delete require the exact local revision and a command UUID;
command replay returns its original receipt. Identical canonical JSON and a
repeated tombstone preserve the content revision. Revisions are local CAS tokens,
not cross-device ordering. Account/node checks, the original transaction fence,
context rules and 64 KiB bound remain in force; `route` is never stored.

Private grants and bindings are configured through trusted local Rust or the
private `rpc::serve_local` UDS. A Library bearer or a successful ordinary
`Rpc::new` Authorizer cannot issue, accept or revoke a private grant/binding, or
read/write browser-watch configuration; request headers cannot confer authority.

```text
trove --socket SOCKET credential private issue --input grant-request.json --output grant.json
trove --socket SOCKET credential private accept --input accept-binding.json
trove --socket SOCKET credential private revoke GRANT_UUID
trove --socket SOCKET credential status ACCOUNT_UUID
trove --socket SOCKET credential resolve ACCOUNT_UUID --expected-revision REV --command-id COMMAND_UUID
trove --socket SOCKET credential restore ACCOUNT_UUID --expected-revision REV --command-id COMMAND_UUID
```

`issue` reads `GrantRequest { account_id, peer_id }` and writes its capability only
to a newly created 0600 file. The grant binds the issuing Owner, peer, exact
Account identity and `credentials` resource. A holder on the authorized transport
can read, send and acknowledge credential states through `PrivatePage`,
`PrivateReceive` and `PrivateAck`. `accept` reads the full
[`AcceptBinding`](src/account_private.rs): explicit shared Account identity/local
settings, stable binding UUID, actual Library `pair_space`/`pairing_id`, pinned
remote node, issued grant and both expected revisions. The receiving Owner
creates a new Account as Bootstrapping in the same transaction that verifies
the enabled Library Pair. A failed admission rolls back the Account. The
authorized initial pull completes Bootstrap. Private input is
bounded to 64 KiB; omit `--input` to use private stdin. Input files must be regular
files without group/other permissions. Resolve/Restore read complete context JSON
from private stdin. Capabilities and payloads never enter CLI diagnostics.

`CredentialStatus` exposes only presence, local revision, phase and non-secret
sync state/counts. Saved/Ready means local material is available. Pending means
authorized peers have not durably confirmed the current state; Synchronized
requires those confirmations. No configured members means LocalOnly. None of
these states proves site authentication or paid access. Each Management consumes
its local admitted projection.

### One-way credential pull

Issue on the source's local Management UDS with the exact Account UUID and the
receiving Owner as `peer_id`. Keep the original request and its issuing receipt
together. The source grant binds the Account and its `credentials` resource.
The direction restriction comes from the dedicated authenticated HTTPS source
endpoint, which permits Identify, PrivatePage and PrivateAck. A source exposing
only the original Library endpoint needs the dedicated endpoint for this mode.

On the receiving host, feed the following structure to
`trove --socket "$DEST_MGMT" credential private accept` on private stdin.
The two Owner IDs must be distinct. Copy provider and remote ID from the
source's registered Account. Select the local label and enabled flag explicitly.

```json
{
  "account_pull_only": {
    "account": {
      "command_id": "<command UUID>", "account_id": "<account UUID>",
      "provider": "<provider>", "remote_id": "<remote ID>",
      "label": "<local label>", "enabled": true, "expected_account_revision": 0
    },
    "binding_id": "<binding UUID>",
    "destination_node": "owner-<destination UUID>", "destination_workspace": "<destination workspace>",
    "source_node": "owner-<source UUID>", "source_workspace": "<source workspace>",
    "issuance": {
      "request": {"account_id": "<account UUID>", "peer_id": "owner-<destination UUID>"},
      "provider": "<provider>", "remote_id": "<remote ID>",
      "receipt": {"grant_id": "<issued UUID>", "audience": "owner-<source UUID>", "revision": 1, "token": "<issued token>"}
    },
    "expected_binding_revision": 0
  }
}
```

Local admission creates the Account in Bootstrap and provisions the independent
pull relation in one transaction. The receipt contains `binding_id`,
`binding_revision` and `account_revision`. Exact admission replay returns the
same revisions. Normal Pair restoration only uses its own registered Pairs.
The receiving host can register up to two source Clients by Owner, each with its
own HTTPS certificate and dedicated transport token.

Run the CLI on the destination with `trove credential private sync`. Omit
`--input` or pass `--input -` to read private stdin. `--input PRIVATE_FILE`
accepts an owner-private regular file. The five required fields are

```json
{
  "management_socket": "<absolute path to destination management.sock>",
  "binding_id": "<binding UUID>", "expected_revision": 1,
  "destination_node": "owner-<destination UUID>", "destination_workspace": "<destination workspace>"
}
```

Each pull checks the actual local Owner and workspace, resolves the persisted
source Owner and verifies its Identify response for the bound source workspace
before sending the account capability. The first page starts without a cursor.
Each request admits one resource. A source ACK follows the destination commit.
The source can supersede an entry before confirming it, in which case the CLI
drives another page. The same protocol handles updates, conflicts and tombstones.

Success writes one JSON line to stdout. `state` is `confirmed` with
`confirmed: 1` for a current source ACK, or `idle` with `confirmed: 0` on
an empty poll. `applied` holds the last committed credentials entry's
`epoch`, `position` and `digest` (or `null` before one is available).
An empty replay retains that entry. `through` carries the page's scan cursor
and can advance beyond the credentials position.

For an independent read on the issuer, run
`trove --socket "$SOURCE_MGMT" credential private ack-status` with the
original `{"account_id":"<UUID>","peer_id":"owner-<destination UUID>"}`
on stdin. It returns the issuing `owner` and the single matching public
`progress` row. Match `scope`, `peer_id`, `resource` and `status: "synced"`,
then compare `acknowledged` and `acknowledged_digest` with the receiving
`applied` entry. Source hosts running the original issue command support its
four-field grant receipt. The separate per-member status command requires the
updated source Management service and CLI.

`--watch` polls every two seconds after success. Transient errors and
superseded entries back off from 250 ms up to ten seconds. A one-shot run
returns `conflict` after eight consecutive superseded pages. Sync failures
exit nonzero and write only `{"state":"failed","code":"<code>"}` to stderr.
Watch retries use `"state":"retrying"`. The public codes are `invalid_input`,
`permission_denied`, `conflict`, `unavailable`, `deadline_exceeded`,
`failed_precondition`, `not_found`, `unsupported`, `invalid_receipt`,
`interrupted` and `internal`. SIGINT and SIGTERM stop the watch.
To revoke the receiving relation, feed the four sync fields after
`management_socket` to `trove --socket "$DEST_MGMT" credential private revoke-pull`.
Source grant revocation uses the original `credential private revoke` command.

## Explicit browser credential refresh

Browser capabilities belong to the product's registered declaration. Native
`register` and `attach_plugin` require an explicit optional declaration; `None`
means the plugin has no browser credential capability. The CLI reads
`--browser-credentials FILE` within the contract budget and sends
`PluginRegistration.browser_credentials_json`. Management validates the
provider binding and computes the canonical declaration digest for the exact
registered artifact. Adding an ordinary site needs declaration JSON, not a new
provider enum, database, service or SDK.

`PrepareBrowserCredential(AccountKey)` first observes the enabled Account,
Account revision, credential presence/revision and actual node in the original
metadata transaction. After that transaction ends, Management looks up the
registered declaration and returns its `RuleRef` and public collection rules.
It does not read the credential payload or create a durable grant. The browser
target uses this response; an unregistered or undeclared provider cannot prepare.

`RefreshBrowserCredentialRequest` contains the original account/node/revision
binding and `refresh_json`, the complete contract envelope including rule
reference, origin, timestamps and materials. Management requires the exact
currently registered provider, artifact and declaration digest. It retains the
registration mutex through the original Store transaction's CAS, so removal or
replacement cannot cross an accepted write. The lock order is registration then
metadata; Prepare releases metadata before acquiring registration. Contract
validation runs again at the transaction boundary so expired material cannot
be committed after waiting for the database lock.

The host-held declaration maps only validated materials into the Account's
local private projection. Unrelated settings, signing rules and DRM options
remain intact; declarations cannot write `route`. The existing Account and
credential CAS, explicit delete/restore boundary and complete 64 KiB context limit
remain authoritative. Saving material does not authenticate the Account's
immutable `remote_id` or assert that an upstream request succeeded.

```text
trove --socket SOCKET plugin register PROVIDER ARTIFACT EXECUTABLE --browser-credentials DECLARATION.json
trove --socket SOCKET credential prepare-browser ACCOUNT_UUID
trove --socket SOCKET credential refresh-browser  # Typed ProtoJSON on private stdin
```

The refresh CLI calls the RPC once and prints only `CredentialStatus`. Contract
errors retain their typed causes; diagnostics expose fixed classifications,
never material or parser input. A lost reply after dispatch remains unconfirmed;
credential status cannot identify which writer advanced a revision. No automatic
retry, credential read RPC, second store or file-store fallback is added. Existing
session expiry, claimed-write ownership and receiver/transport close behavior
remain in force.

Generation, compilation and actual execution are tracked by the central
validation queue; this API description does not establish live-site acceptance.

## Automatic browser collection

`credential watch put` reads a typed `PutBrowserWatchBindingRequest` on stdin:
`binding` contains `binding_id`, `account_id`, `browser_id`, `tab_id`, `page_url`,
`extension_origin` and `enabled`; `expected_revision` is zero for creation and
the returned revision for edits. Use `enabled=false` with CAS to stop a binding.
`credential watch status` lists the complete configuration with local credential
and sync status; it does not expose the live collector stream or secrets.

```text
trove --socket SOCKET credential watch put       # typed ProtoJSON on stdin
trove --socket SOCKET credential watch status
```

The same database stores only this non-secret configuration and its revision:
at most sixteen bindings in total, including disabled ones. The native per-profile
watch and display status use the same cap; their 32 KiB control-frame budget still
applies to the complete snapshot. Binding/account/profile
IDs are canonical UUIDs; the selected page is canonical HTTPS without userinfo,
fragment or port, and the extension origin is exact. Each profile/account pair
is unique and all bindings in a profile use one extension origin. An enabled
configuration uses the current registered declaration through Prepare; disabling
does not require an available rule or Ready credentials. No rule, collection,
context, material or dirty queue is persisted with the binding.

The host owns `browser_credentials::AutomaticSession::start(management,
owner.changes(), native_directory)`. It groups enabled bindings into one native
subscription per profile, obtains current RuleRef/collection through Prepare,
and prepares again before each collection. Startup/reconnect resamples enabled
bindings. Rebinding cancels and joins the old listener
before using the new page/tab. Conflict, Deleted and Bootstrapping stop automatic
writes; missing permission needs explicit browser authorization, and PageNotFound
does not delete an Account. An unconfirmed write suspends further automatic
writes for the unchanged binding. `snapshot()`/`states()` expose collection,
saved credential and sync state separately, with site authentication Unverified.
Call `close().await` before closing Management; it joins subscriptions and any
accepted write. This documents the implementation, not a NAS or live-site PASS.

## Single browser Capture

`Start` adds field 6, `captured_file: CapturedFileInput`, alongside the unchanged
fields 1–5. `CapturedFileInput` contains `capture_v1_json: bytes` and
`media_id: string`. Management immediately decodes the bytes as Capture v1.
It accepts any validated Capture provider with exactly one media and its canonical
`media_id`, matching Source/plugin `trove.<provider>`; generic `browser` source keys
remain forbidden, and site-specific key authenticity is checked by the plugin.
This input requires
`anonymous=true`, absent `account_id`, empty `context_json`, and an explicit
Direct, Node or Pool route. Local, mixed inputs, expired captures and identity
mismatches are rejected. Here `anonymous` means no node Account lookup; the
Capture may still contain authorized upstream headers.

Submit the normal immutable single-file Source/command first. Admission checks
the frozen binding and current Source revision, enabled state, execution node,
provider, remote ID, workspace, parent and entry name, plus the registered
artifact. This path preserves `expected_root=None`: the initial describe-only discovery fixes
the file version. The complete Capture stays in execution memory and is never
written to a credential record, job binding, Target or log.

Only a fresh Pending/attempt-0 command can begin this path. The actual Ingest
`ContextPreparation` receives its first durable Attempt, acquires the original
RoutePermit with that invocation, and retains the permit before checking Source
again and encoding the concrete browser context. Input JSON and the **complete
encoded context**, including RouteLease, must each fit the existing **65536-byte**
management budget. Capture's 512 KiB envelope and five-minute lifetime, and the
provider's own limits, are unchanged. There is no truncation or fallback.

The existing execution registry owns preparation, provider work, disk/SQL and
completion drain. Cancellation, route revocation and Management close all join
the original RunHandle; explicit route release follows that join. Typed
preparation errors and subsequent cleanup errors remain separate causes.
Dropping a StartJob/Execution observer does not cancel accepted work. Completed
and Cancelled commands retain their original result; failed/paused attempts and
previous unsuccessful local executions cannot accept a replacement Capture.
Across process loss there is no new durable Capture-admission ledger: a caller
with an unknown Start outcome must query/wait for the same command, never replay
Start or replace its Capture. Ordinary Start keeps its existing behavior.

The NAS CLI input is:

```text
trove --socket <actual-private-management.sock> job start <new-submitted-command>
  --anonymous --node <selected-node> --capture-stdin --media-id <canonical-media-id>
```

`--direct` or `--pool` can select the corresponding existing route instead.
`--capture-stdin` requires `--media-id` and conflicts with `--context-stdin`,
`--account` and `--local`. Its stdin is the full Capture, at most 64 KiB. StartJob
waits for the owned execution. On Ctrl-C this CLI sends CancelJob and observes
both the cancellation and original Start result; a connection failure leaves
the remote disposition to GetJob/WaitJob, without an automatic retry.

`trove-browser-consume --capture-id <capture-id> --media-id <canonical-media-id>`
performs exactly one authenticated POST to the existing
`http://127.0.0.1:19281/v1/browser/captures/<capture-id>/claim` endpoint. Its separate
32–256 ASCII-byte consumer token arrives on private stdin (one optional line
ending); it is never an argument or environment setting. Establish the private
stdout pipe before starting it: terminal, regular-file and socket output are
rejected before claim. The parent owns and protects both pipe endpoints. The
consumer disables system proxies, redirects and retries, uses the existing
30-second receiver request bound, retains at most 64 KiB+1 response bytes, and
rejects oversized, expired, multi-media or mismatched Captures. Only the validated
Capture is written to that pipe; stderr contains fixed failure categories.
No JSON/header/URL/token is logged or written to a payload file. A broken pipe
or lost claim response is an unknown handoff, not permission to claim again.

The coordinator connects this pipe through its existing authenticated Remote
SSH pipe to the exact NAS CLI, retaining every real process wait and EOF. No
Management network router, capture service or second job owner is introduced.
Do not tee or persist the Capture pipe. Only a new actual NAS Ready can admit a
run with this candidate. A Job/mapping must prove one completed file; same-NAS
Item/Ready and authenticated bounded readback are separate evidence, followed
by the original provider/helper/CLI/NAS/PG shutdown. A consumer exit or helper
receipt proves none of those later steps.

`browser_capture_product_contract` contains the directly affected contracts:
actual browser ELF through original Host/weft-ingest, retained-permit completion barriers,
encoder/cleanup dual failure, cancellation/revocation/close/body EOF, queued
cancellation, Source revision fencing, ordinary Start, typed CLI refusal and the
real helper receiver/consumer pipe. The actual-provider cases are opt-in and
require `TROVE_BROWSER_BIN`, `TROVE_BROWSER_SHA256` and the compiled
`TROVE_BROWSER_ARTIFACT`; tests never build a provider. The receiver case owns
loopback port 19281 only if it is already free. These new contracts were added
as source only; central lock resolution, generation, compilation and execution
remain required. They do not establish actual MV3 permission or NAS acceptance.

## FileHost composition

Create the existing platform services once. Pass the **same database and node**
to every service; the product store borrows the platform pool and does not close
it. Provision PostgreSQL through the platform's explicit entry point.
`ManagementStore::open` initializes Management schema **10**, including the local
subscription runtime and run history, browser-watch table and durable UUIDv7 reservations for mount and import
identities, on the platform Store with account-private storage.
These are separate version checks. Existing incomplete or older layouts are
rejected without migration or fallback; Management does not initialize or repair
the platform's private tables.

`ManagementStore::check_offline(&impl sea_orm::ConnectionTrait)` borrows the
caller's existing read-only connection. Common validation checks records,
receipts, private Account bindings, watch configuration and file bindings.
External operation checks reject live dispatch fences. All checks page bounded rows and validate typed
payloads and references. Original weft-ingest job keys/digests and historical target proofs
use the borrowed weft-ingest point readers. A valid unsubmitted intent may have no weft-ingest row.
Credentials are not returned, and reads do not initialize tables or start workers.

`check_recoverable(&impl ConnectionTrait)` obtains the real metadata node from
weft-ingest's recovery precheck. `recover_offline(&DatabaseConnection)` is the sole
Management maintenance wrapper. It takes the metadata lock and recovers external
dispatch fences in the same transaction.
It never calls `open`, performs DDL, starts a Host or contacts a provider. The
adapter retains its writer/source/host exclusions through close and final
read-only Check. Schema admission uses the current product and platform versions
above.

Recovery marks this node's dispatch fences as drained Unknown. Foreign ownership is
rejected. An Unknown result keeps its guard and requires reconciliation.
Provider policy, including timestamps and remote status interpretation, remains
inside the provider plugin.

```rust,ignore
let mut management_store = trove_management::ManagementStore::open(&platform).await?;
management_store.attach_owner(&owner); // Existing Arc<weft_core::service::Owner>, same DB
let management = trove_management::Management::new(
    management_store,
    platform.clone(), // Arc<weft_storage::Store>
    ingest.clone(),   // Arc<weft_ingest::IngestRuntime>, same DB/CAS/node
    host.clone(),     // Arc<weft_plugin_host::Host>
    Some(routes.clone()), // Arc<weft_route::RouteRuntime>
    logging.clone(),  // Arc<weft_host_logging::Logging>, the one host output
);
management.attach_plugin(already_registered_handle, None).await?; // No browser capability
```

Alternatively `register(registration, declaration)` takes the existing Host
`Registration` and `Option<Declaration>` to start or attach an actual plugin process.
Registration and attached handles
are bounded to 64. `plugins` and `remove_plugin` operate that host's handles;
registration is an explicit host action after restart.
Browser-capable plugins pass `Some(declaration)` to either method. The store
retains only a weak reference to the original Owner; committed private/config
changes wake that owner's observers without starting another worker or pool.

| Native entry | Contract |
| --- | --- |
| `management.store.mutate(api::Mutation)` | Canonical nonnil UUID identities; create at revision zero, otherwise exact revision. Same command/input returns its original receipt; changed input conflicts. |
| `get`, `lookup_remote`, `list`, `changes` | Account, one-time Source and subscription provider route records, provider remote-identity lookup and live keyset pages of 1–128 records. |
| `put_credential`, `resolve_credential`, `restore_credential`, `delete_credential`, `credential_state` | Same-database private projection with exact local revision and command UUID. Content changes advance revision; canonical no-ops do not. Public status contains phase/sync metadata, never the bounded 64 KiB payload. |
| `submit(api::Submit)` | Commits the one-time Source intent, ingest job and start policy in one transaction. Omitted `start` means true. Use false to defer dispatch until Start supplies its route and account. |
| `start(api::Start) -> Execution` | Explicit account XOR anonymous plus local/direct/node/pool route. Owns the full operation and route release; dropping an observer does not drop work. |
| `Execution::wait`, `wait`, `job`, `jobs`, `pause`, `cancel` | Real weft-ingest attempts/states. Each execution has its own cancellation signal, including credential/route waits. A delayed weft-ingest submit is drained and durably withdrawn before cancellation completes; observers share its final result. A wait with no local execution cannot turn a pending job into success. |
| `mappings(api::MappingPage)` | Pages weft-ingest's durable target results. Reports only published Item IDs and their primary Entry/parent mapping; additional parents use the existing Item `parents` API. No second publication catalog is populated after download. |
| `resolve_local_source(api::ResolveLocal)` | Describes the registered `weft.local-import` root with an empty target and `{"root":"/absolute/path"}` to persist the plugin's stable target ID. |
| `routes`, `enable_route`, `put_route_pool`, `import_routes`, `subscribe_routes`, `refresh_routes` | Real shared route catalog/runtime; direct routing still requires an explicit selection. |
| `log_status`, `set_log_filter` | The existing host logger's bounded output/status and dynamic filter. While running, the returned status also requests a shared diagnostic snapshot through this logger's dispatch. |

The NAS starts one subscription scheduler for its configured workspace. Catalog
Items hold public configuration. The local runtime row holds the committed
head, retry and skip keys, backfill windows, pause reason and active command.
A due run freezes its command, provider artifact, execution node and selectors
together with the Weft Job. Pausing prevents new admissions. Reassignment
runs on the scheduler for that workspace after the subscription is disabled
and its active run and queued discovery previews have drained. Either paired
node can edit the interval. A remote assignee can retrieve the original binding
after completion or a later reassignment.

### Earlier incremental checks

An ordinary incremental discovery can request an earlier check in its terminal
`candidate_checkpoint`. A JSON object may include a top-level integer
`trove_next_check_at_ms`. For example, `{"cursor":"page-2","trove_next_check_at_ms":0}`
requests another run immediately. Positive values are absolute UTC Unix
timestamps in milliseconds. A future timestamp can schedule an empty result
for an earlier check even when the checkpoint is unchanged. If a positive
deadline falls after the run starts and at or before settlement, the scheduler
schedules one immediate follow-up. Zero and timestamps already due at run
start require a changed, nonempty checkpoint payload, ignoring this field
and JSON formatting. A hint can only shorten the configured interval.

The host commits the due time with the checkpoint after successful publication
and projection, including an ordinary `run-now`. It saves and returns the
original bytes and never reuses a hint from an earlier run. Missing, invalid
and negative hints leave scheduling unchanged. Retries, quarantine, backfills,
previews, failures, pauses and cancellations keep their existing rules.
After restart the scheduler uses the saved due time and the usual account
and backoff checks.

### Host-local route subscriptions

Run the following commands against each execution host. Replace
`--profile PROFILE` with `--socket SOCKET` for the private local management
socket. Remote writes use the same authenticated HTTPS Management service as
`routes import`, with both the Library bearer and the distinct node management
capability. Pair or Library access alone grants no authority. There is no URL,
document or credential export.

```text
trove --profile PROFILE routes list
trove --profile PROFILE routes subscribe FEED_ID --node EXISTING_NODE < private-url
trove --profile PROFILE routes refresh FEED_ID --node EXISTING_NODE
trove --profile PROFILE routes list
trove --profile PROFILE routes disable NODE_ID
trove --profile PROFILE routes enable NODE_ID
trove --profile PROFILE routes put-pool < pool.json
trove --profile PROFILE routes provider PROVIDER --workspace WORKSPACE
```

Supply one HTTPS URL on private stdin, at most 8192 bytes plus an optional
line ending. Choose an unused public feed ID. Each fetch requires either
`--direct` or `--node NODE_ID` on the target host. Proxy failure stops the
request. A host without direct access needs an existing enabled node, which
can also be provisioned with `routes import` from private RouteImport JSON.
The host verifies TLS, refuses redirects and userinfo, requests Clash YAML
and allows 20 seconds including lease acquisition and at most 1 MiB of body.
Only the existing Weft route parser's supported Trojan TCP profiles are accepted.

`subscribe` assigns free listener ports starting at `--first-port` (default
19001). `refresh` uses the host's stored URL and starts new allocations at
the lowest existing port of that feed. Same-name nodes keep their IDs, ports
and enabled flags. A refresh that would remove or rename an existing node
fails before staging, since pools, provider overrides and queued jobs may
reference even a disabled node. Use a new feed ID for a changed lineup and
explicitly reselect the desired nodes. The fetch choice is per call and
does not change provider policy or other hosts.

Unchanged downloads leave the current generation running. A successful
change acknowledges staging. Check `routes list` for
`candidatePending` while existing leases finish and the engine validates the
candidate. The active list shows public feed IDs, counts and each node's
`subscriptionId`. Use public labels for IDs and node names. Check the active
node and pool selections before configuring provider policy.

### Subscription provider policy

Use one subscription provider route on the execution node to select the route
for future network runs in a workspace. The provider policy takes precedence
over the subscription's own route when the local scheduler admits a new job.
Already admitted jobs keep the frozen selection through retries and restarts.
Omit `config.route_policy` from a new subscription to inherit this policy.
An inheriting subscription waits for a configured provider route on its
publishing and execution node. Keep an explicit route for remote execution.
Accounts, checkpoints and history are independent of the route record.

First use `trove --profile PROFILE routes list` to identify a route in the
execution node's catalog. Write a policy with the existing revisioned mutation
command. Replace the example values and use two fresh UUIDv7 IDs for creation.

```sh
trove --profile PROFILE mutate <<'JSON'
{
  "commandId": "COMMAND_UUID",
  "expectedRevision": "0",
  "record": {"subscriptionProviderRoute": {
    "id": "POLICY_UUID",
    "workspaceId": "WORKSPACE",
    "provider": "PROVIDER",
    "route": {"node": "ROUTE_NODE"}
  }}
}
JSON

trove --profile PROFILE routes provider PROVIDER --workspace WORKSPACE
```

To edit the policy, reuse its record ID, supply its current revision and use a
new command ID. Retry an interrupted mutation with its original command ID and
payload. A route may select a node, a pool or explicit Direct. Set `inherit` to
`true` in place of `route` to use the recorded policy of each subscription.

To retain a historical window while resuming ordinary increments, pass `--archive`
to `subscription backfill` with its ID, exact bounds, dry-run mode and current
`--expected-revision`. Archive on a drained subscription keeps the original
completion, preview and command receipts. A later explicit backfill at the new
revision can schedule that window again.

An authentication failure records the credential revision read for that
attempt. The subscription digest shows the pause and clears its next check.
Refreshing credentials on the execution node lets the same file job reclaim
its original command and quota slot. If the locally registered provider artifact
changed, the scheduler settles the failed job and admits a new command from the
committed head and retry queue, respecting provider delays. A disabled
subscription can finish an explicit discovery preview after refresh.
Each preview records its own history.

For an ordinary local job, the first credential refresh can trigger an immediate
recheck. From attempt 2 onward, a credential pause with a diagnostic starting
with `plugin.rpc/permission_denied/` requires both a newer ready credential
revision and one subscription interval (at least five minutes) since the latest
pause. More refreshes during the wait do not restart the interval. The scheduler
uses the time in the persisted pause UUIDv7 and keeps the job paused if that
time is unavailable. This wait applies only to reuse of the same binding and
artifact. Explicit `subscription resume ITEM_UUID --clear-credential-pause`,
sign-in failures, remote execution, previews and backfills keep their usual rules.

To investigate, compare the active command's attempt and diagnostic with the
credential status on the execution node. An unchanged revision and an interval
still in progress both show a credential pause with no next check in the digest.
This wait does not populate `retryDecision` or `retryWaitMs`. The poller emits
no per-check retry event.

The scheduler projects public metadata for durable File publications. A
transient projection failure can keep the command active for another attempt.
A terminal defect such as an invalid metadata envelope is recorded in
`subscription-projection-quarantine` and acknowledged so healthy siblings and
the checkpoint can settle. A file-only publication keeps its original File
item. An exact retry key can clear on projection, exclusion or terminal
quarantine. Ordinary runs retain bounded target/version exclusions across
runs, so a matching version can be skipped while a new version can proceed.
Backfills settle their own windows. Previews preserve the head and file store.
After settlement, compaction retains the receipt and releases a quota slot.

Subscription listings load each catalog page with at most 16 detail reads
in flight. They validate the entire stored property map in cursor order
before observing runtime state. A page remains a live read and the storage
actor still serializes its work. A background scan can delay a read window.

`subscription summary` reports the active command when present, otherwise
the newest command. Before the first run the command counts are `null`.

- `last_skipped` and `last_skip_counts` report skipped source records and
  attachments for that command. Each omission contributes one primary reason.
  An aggregate without evidence retains its full count under unknown unit
  and reason. Reasons contain no source identifiers or diagnostic text.
  A completed target requires a matching version and local Ready bytes to
  count as already downloaded. Filters, deletion and quarantine are separate.
- `last_preview_candidates` counts proposed targets received during a dry
  run, including pages received before an error. Preview leaves publication
  and the subscription checkpoint untouched. The run history retains the
  breakdown for each attempt. Job and result pages report whole-command counts
  independent of target pagination and compaction.

- `last_published` and `last_failed` are the stored run counters. Published
  files can still fail Catalog projection. Failed includes quarantined targets
  at settlement and can also reflect other target or command failures. Both
  counters can still be zero while a command is running.
- `last_projection_quarantined` counts durable Catalog quarantine records
  for that command alone, including records written before settlement. A
  completed command, empty retry queue or zero pending projections can coexist
  with quarantined files.
- `settled_quarantine_count` counts target exclusions still retained by this
  subscription across settled ordinary runs. This bounded set can change or
  evict entries. A same-version exclusion adds no quarantine to the new command.

Providers opt individual subscription targets into automatic history scans
with `continuous_history: true` in the manifest. The flag defaults to false.
The summary reads the most recently started unarchived history window from
`runtime.backfills`, independent of the latest command or any manual windows.
Use `history_window_id` to match runs across batches. `history_completed`,
`history_started_at_ms`, `history_last_finished_at_ms` and `history_next_at_ms`
describe that window. `history_batches`, `history_scanned`, `history_published`,
`history_skipped`, `history_skip_counts`, `history_failures` and `history_gaps`
are cumulative. Only committed batches advance the skip breakdown.
These fields are `null` without such a window. Unset times are also `null`.
The summary omits window bounds, cursors and the internal scope.

The dispatcher owns each accepted submission through its SQL commit and retries
when execution capacity becomes available. An admitted Start records its account
and route for restart. A per-call context or capture clears the saved selectors.
A user pause persists until an explicit Start. On restart an admitted placement
resumes its download or unpublished derivation when its host processor is ready.
A placement created without Run waits for its first explicit admission.

Records contain business identities only. The change journal replays typed
business commands through `mutate`; a consumer advances its own change cursor
only after the corresponding receipt. It is an explicit replication API,
not automatic full-database copying. Account context uses the separately
authorized Weft private sync path and never enters that journal. Job state and
external operation evidence remain in their execution database.
Each one-time Source binds its workspace, provider, remote ID and execution node at creation.
The entry name is required. Its parent Item must exist when ingest publishes below it.
Labels and enabled state accept revisioned updates. Recurring work uses Catalog subscriptions.

Use `rpc::Rpc::new(management, authorizer)` with
`api::ManagementService::register` to compose into the host's existing Connect
router. The mandatory `rpc::Authorizer` callback receives `RequestContext`;
FileHost supplies its actual authenticated management authorization. For a private
Unix socket, `rpc::serve_local(management, listener, stop)` consumes a listener
owned by FileHost in a private directory; it rejects remote/pair headers. It admits
at most 8 connections with 16 streams each, a 1 MiB request body and bounded
Connect element/message memory. `rpc::connect(path)` returns the real generated
Unix client. There is no additional JSON-over-IPC business protocol.

On shutdown, stop admission at the hosting transport, call
`management.close().await`, and join the transport. Management stops
new admission, cancels its owned workers and drains external work,
including original weft-ingest handles and retained route permits. It then closes
ingest and joins the ordinary file executions. Then close the
shared plugin host, route runtime/Owner, files and database; close the one
logging owner last. Management does not own those shared services' final close.
Drop signals cancellation; explicit close is required to observe cleanup.

`GetStatusDigest` reads the live route, admitted execution and public credential state.
Queued jobs are durable pending rows on this node. Throughput is the sum of the
mean received-byte rates of active observed ingest tasks. Database size is the
PostgreSQL database size or SQLite page count times page size. CAS size counts
distinct Ready content bytes. Volume capacity and availability come from the
filesystem hosting the attached CAS.

`QueryLogs` reads the active host JSONL and its retained rotations in append
order. Its time bounds are inclusive. Level, provider, subscription and job
filters are exact and combine with AND. A page defaults to 32 entries and
accepts up to 128. Use its next cursor to read another page. `TailLogs` starts
at the current end or resumes after an entry cursor. An expired cursor returns
`OutOfRange`. Both calls project structured host fields, typed codes and
verified public provider IDs. Private diagnostics stay in the host files.

`log_status` (Connect `GetLogStatus`, CLI `logs status`) exports
`weft_core::diagnostics::emit_snapshot` synchronously while the logger is running,
including bounded `file_io.active` and `file_io.active_phase` events with phase
and wait reason. Counts are sampled after export so any admission losses are
visible in the response. The host filter still applies; filtered records are
not output losses, and status is not a flush or durable-task receipt. Closing,
closed and failed logger queries only read status and counters. Changing the
filter returns the same status path under the new filter. Management creates no
timer; native host supervision supplies periodic exports.

The first finalized worker error survives close and repeated observers with
one `Failure.id`. RPC exposes the ErrorId/code; the host logging output retains actual
typed causes within its existing bounds. Actual SeaORM driver codes are
preserved where available. Current Weft `RouteError` and some `StoreError`
variants discard underlying causes; this product does not invent SQLSTATEs.

## External operations

Configured Session Inspect and external operations use a one-time Source and an
Account. Selection records the source and account revisions of the material's origin.
The service exposes Select/Quote/Confirm/Dispatch/Get/List/Cancel/Inspect/
PublishOperation. Selection is not payment consent. The external actor retains its
fence and exact confirmation, uses the accepted reference for inspection, and pins
the inspected Ready target for weft-ingest publication. See [external/README.md](src/external/README.md).

Session and external operations share the typed Integration messages. External
publication returns the original weft-ingest references and completed receipts.

Ordinary file bindings use a stable source scope independent of command, placement,
artifact and credentials. Uninspected roots have `expected_root=None`. Job queries
preserve Full, Compacting and Compacted: Full carries the actual optional attempt
and revision; summaries omit both and return the original bounded typed receipt
and counts. No object revision or invented zero stands in for a removed job detail.
`ListJobs` pages file Binding IDs and then reads their real weft-ingest results; its cursor
advances over unsubmitted intents without inventing a job. External jobs in
the shared namespace are accessible through the operation methods.

## CLI

The examples below use `--socket PATH` before the first subcommand. Data is typed
JSON on stdout; diagnostics are on stderr with a nonzero failure exit. RPC/provider
text is never echoed by the CLI. Credentials and subscription import URLs/content
enter via stdin.

```text
trove --socket SOCKET mutate                    # Mutation JSON on stdin
trove --socket SOCKET lookup source PROVIDER REMOTE --workspace WORKSPACE
trove --socket SOCKET list source --workspace WORKSPACE --limit 64
trove --socket SOCKET changes --after 0 --limit 64
trove --socket SOCKET credential put ACCOUNT_UUID --expected-revision 0 --command-id COMMAND_UUID # context JSON
trove --socket SOCKET credential delete ACCOUNT_UUID --expected-revision REV --command-id COMMAND_UUID
trove --socket SOCKET plugin register PROVIDER ARTIFACT EXECUTABLE --browser-credentials DECLARATION.json
trove --socket SOCKET resolve-local             # ResolveLocal JSON
trove --socket SOCKET job submit                # Submit JSON
trove --socket SOCKET job start COMMAND_UUID --account ACCOUNT_UUID --direct
trove --socket SOCKET job start COMMAND_UUID --anonymous --local --context-stdin
trove --socket SOCKET job wait COMMAND_UUID
trove --socket SOCKET job cancel COMMAND_UUID
trove --socket SOCKET job mappings COMMAND_UUID --limit 64
trove --socket SOCKET operation select          # ExternalSelect JSON
trove --socket SOCKET operation quote           # ExternalQuote JSON
trove --socket SOCKET operation confirm         # ExternalConfirm JSON
trove --socket SOCKET operation dispatch        # ExternalDispatch JSON
trove --socket SOCKET operation inspect         # ExternalInspect JSON
trove --socket SOCKET operation publish         # ExternalPublish JSON
trove --socket SOCKET maintenance --stdin       # Node maintenance command JSON
trove --socket SOCKET routes import             # RouteImport JSON
trove --socket SOCKET logs filter trove=debug
```

Use `--node ID` or `--pool ID` for a selected proxy route. Local routing is
restricted to anonymous `weft.local-import`; its per-call context contains the
same root used to resolve the source. `job start` translates Ctrl-C into the typed cancel call and awaits cleanup. There is no embedded daemon
or installer in the CLI; FileHost owns the host and its startup protocol.

### Node maintenance

`maintenance --stdin` accepts a [`Command`](src/maintenance.rs) on the local
administrator socket. Save a `put_plan` command with a library workspace, local
node ID, UTC window, interval, idle time, and ordered steps. Use
`expected_revision: 0` for a new plan and its saved revision when editing or
triggering it. Enabled plans are scheduled automatically. A manual `trigger`
returns the same run for the plan revision and current time slot. Use
`latest_run` with the plan ID to discover scheduled runs and `get_run` with the
run ID to observe progress. `cancel` returns after the run's admitted I/O drains.

`inspect_cas` reports missing, corrupt, and possible orphan objects.
`adopt_history` reads the content hash and decimal byte length from each row
of a frozen UTF-8 TSV. It verifies the inventory SHA-256 and source directory
device and inode, then resolves each hash through two shard directories.
The historical source and CAS must share a mount for hard links, and source
inodes must remain immutable while referenced. An individual large object may
exceed the batch budget and yields at the existing CAS cancellation boundaries.

`report` pages findings in append order. Send the returned `next` value as
`after` to continue a page, or poll from `through` to see later findings in the
same run. Each finding carries its input version and an optional reason code.

`reclaim_expired` scans the selected library's expired members using the
server's UTC deadline. It rechecks active references across the local database
and holds the attached CAS's exclusive use gate through storage and SQL
settlement. Held or unproved objects are recorded for a later run. Query
`get_reclamation` with the original `trash_id` for the local node receipt.
The journal resumes a prepared removal after a restart and updates local Ready
facts once the blob is absent. Inode allocation and external links remain
separate observations from the logical bytes unlinked.

An incremental subscription can retire its source directory alias when the
original publication ledger and the current edge prove the same ownership.
A managed paired mount waits for a scoped NAS reclamation grant and the
corresponding Catalog version. It checks local references, then removes the
exact unpinned read cache records and settles its own CAS copy. Use
`get_replica_reclamation` with the authority node ID and original `trash_id`
on the replica's local socket to read its durable outcome and cache totals.

## Validation

The process contract exercises weft-ingest over SQLite and UDS through Full,
Compacting and Compacted job projections and command replay. External operation
tests cover command replay, fencing, recovery and publication proofs on SQLite,
plus contention and recovery across two isolated PostgreSQL pools.

The approved Host `CallCleanup` successor is a required input: this layer keeps
its primary error code, records the separate typed cleanup cause and preserves
SDK correlation. A cancelled primary with failed cleanup remains an error. The
artifact lists the exact Host contacts and source-freeze dependency separately.

## Controlled Inspect Session

`session::InspectSession { command_id, request, route, context }` enters the
original Management external admission and owned-completion path through
`Management::inspect_session`. `request` is the shared Integration SessionRequest:
Inspect only, an actual enabled Account and Source, exact local a/s/c, the current
node and provider/artifact, no prior remote_account, and no subscription or
association in this minimal explicit flow. Source state bytes must equal the
configured Source.remote_id. No synthetic operation, second owner, session table,
credential service, migration or automatic retry is introduced.

The original metadata lock protects the Account, Source and credential snapshot
before the call and again after it. The full authentication fragment belongs in
the existing credential payload. Additional context must be empty or `{}`.
Inspect acquires the original RoutePermit and invokes `Client::session` with a
real Attempt; provider completion, response validation and SQL recheck precede
explicit permit release. The Session path does not use or mutate external
account gates. HTTP GET is an upstream observation; configuring records and
credentials still uses the existing local writes.

`session::SessionReceipt { response, remote_account }` contains the original
validated response and an optional account bound to the exact actual local
credential revision. Authentication also requires byte-equal Account.remote_id.
Unauthenticated responses contain no derived account. The receipt contains the
account key; use the authorized private management path and do not log it as
anonymous data. Email is a current observed key, not proof of permanent upstream
identity, continuity across rename/reassignment, or unobserved remote ABA.

`receipt.external_execution(&request)` checks the receipt/request association,
sets ExternalOperation plus the derived account, and reconstructs both state
scopes from the changed binding digest. Select still verifies current persisted
facts; no durable Session certificate requirement is added. Changed credential
content, deletion and explicit restore advance c and invalidate old inputs;
an identical canonical Put preserves c. Session Inspect does not refresh material
or bypass explicit conflict resolution and restore.

`cancel_session(command_id)` cancels and awaits that original admitted completion.
Dropping an observer only detaches it; Management close cancels and drains the
same work, retaining its original failure and any separate cleanup cause. Session
commands use the existing bounded in-memory admission map. Duplicate observation
is shared while retained, not a durable idempotency/retry guarantee across eviction
or restart. A new invocation must be explicit.

The existing authenticated service adds typed `InspectSession(SessionInspect)`
and `CancelSession(SessionId)`, returning `SessionReceipt`. Execution, reference,
state and digest fields use the existing Integration projections; there is no
business JSON bag. Inspect has no caller-controlled remote revision output.
The existing CLI exposes:

```sh
trove --socket SOCKET session inspect # typed SessionInspect JSON on stdin
trove --socket SOCKET session cancel COMMAND_UUID
```

The explicit cancel command waits for the already admitted Session's drain.
Disconnecting the Inspect CLI detaches its observer; use the original command ID
to cancel, or let Management close drain it. This increment is source-only: the new loopback/SQLite/UDS/lifecycle contracts and actual provider
build must be run centrally before reporting product validation. No real email,
credentials, browser capture or user-info response accompanies the source handoff.

## Browser sign-in update

```sh
trove --socket PATH credential browser ACCOUNT --extension-origin chrome-extension://ID \
  --page-url https://provider.example/home --browser-id PROFILE_UUID --tab-id TAB_ID
```

The selected plugin must already be registered with its validated browser
declaration. The eleven checked-in bundles and additional ordinary sites use
the same declaration-driven Chrome Native Messaging connection; no provider
enum is added to Management. `--native-directory PATH` selects the same
private socket directory as the installed native host; otherwise its existing
default is used. Use `trove-browser-bridge list --page-url URL` with the same
extension origin to obtain non-secret profile/tab IDs. Credentials always require
an explicit selection. No connection code, Scan, Send, cookie file or secret CLI
argument is required. Chrome must have granted the current exact page origin plus
`cookies`; dynamic-header sites also need `webRequest` and their exact API origin.
A missing permission is terminal and requires the popup's one-time
**Allow this site** gesture. No alternate origin/profile or automatic retry is used.

`PrepareBrowserCredential` returns the selected Account/node and current
revisions together with the current provider/artifact/declaration-digest RuleRef
and collection plan, without a secret or new persistent grant. Native collection
uses that target, the exact page/profile/tab and its original five-minute
authorization. `RefreshBrowserCredential.refresh_json` transports the complete
validated envelope, including RuleRef, timestamps and typed materials. The host
retains the declaration and maps only its declared context fields. Registration
removal or replacement cannot cross the credential CAS: the registration mutex
is held through the original transaction's commit.
The local private projection, metadata lock, account/node checks and both expected
revisions remain authoritative. Unrelated context survives the update. An explicit
sign-in can replace anonymous credentials when declared by the provider's guards;
no anonymous fallback is introduced on authentication failure.

Supported declaration capabilities (`cookies_v1`, `request_headers_v1`,
`token_identity_v1`, `session_capture_v1`) govern collection and projection
entirely from each plugin's declared rules. Duplicate, partitioned, wrong-scope,
malformed and oversized cookies fail; no arbitrary browser/page storage is read.
Providers may write fields under nested `credentials` objects or at the Context
top level, enforce origin binding (`allowed_origin` / `origin_matches`), require
existing configuration guards (`one_of_present` / `kind_if_present`), or project
bounded session captures whose expiry is re-checked after acquiring the metadata
lock. Capture-only providers retain the native Capture path, and providers using
non-browser sessions keep their own protocol grammar and immutable Account identity.

Only the sanitized final receipt reaches stdout, with `authenticated:false`.
Updated means the exact returned local credential revision was acknowledged,
including an unchanged revision for identical canonical content; it does not
prove a valid upstream session, Account.remote_id equality, paid entitlement or
accessible content. Lost write acknowledgments remain Unconfirmed and return a
nonzero CLI exit. Ctrl-C/SIGTERM cancels uncommitted collection and drains any
already dispatched Management request through its existing timeout. Neither
cancellation nor reconnect resends a write.

For a user-operated popup, start the existing loopback Session directly:

```sh
trove --socket PATH credential browser-manual ACCOUNT --extension-origin chrome-extension://ID \
  --connection-file /absolute/private/new-connection
```

The Account and its registered declaration must already exist. The listener is
fixed at `http://127.0.0.1:19281`. The connection file is created exclusively with
mode `0600`; an existing path is never overwritten, regardless of its mode. Its
contents are the raw connection token followed by a newline, not JSON or Base64.
After creating the file, stdout emits one public JSON line:

```json
{"event":"browser_credential_manual_ready","endpoint":"http://127.0.0.1:19281","account_id":"ACCOUNT_UUID","expires_at_ms":1234567890000}
```

The user copies the connection code into the loaded extension popup, clicks
**Connect for this session**, selects **Update site sign-in**, and explicitly
submits the update for the selected site. **Check update result** queries the
existing receipt.
This CLI does not navigate a page, select a tab, invoke Native Messaging or
collect browser material. The token, target and credential context never appear
on stdout. It emits at most one actual terminal `browser_credential_receipt`
line with the original typed `receipt` and `authenticated:false`; Accepted and
Writing are not final receipts, and no receipt is invented before a request.

After a terminal receipt, the listener stays available for popup queries until
SIGINT/SIGTERM or the original one-hour Session deadline. Every path after Session
startup, including connection-file or output failure, awaits `Session.close()`.
A claimed Management write is joined through its existing timeout and is never
resent. Exit status is zero only for an acknowledged Updated receipt and
successful output and cleanup; cancellation without an update, a rejected or
unconfirmed outcome, and output or close failure return one. Primary and cleanup
errors are both retained. Closing invalidates the token; the file remains for the
user to remove, and a later invocation requires a new file path.

The existing `browser_credentials::Session` loopback API shares the same target
preparation, typed write and CAS with the native path. The manual CLI is a thin
adapter over its one-request receipt/unknown-outcome and close semantics.
`build.rs` generates the Management Rust/Connect/JSON DTOs from
`proto/trove/management/v1/management.proto` during the central build.

Focused central checks include the browser-contract declaration/envelope tests,
helper native and credential loopback tests, and Management
`browser_credential_contract`, `credential_arguments`,
`--test browser_credentials_contract`, `--test declarative_credentials_contract`
and the related `process_contract` cases. The new-provider contract uses a real
SDK development socket, the original Account/CAS and Direct Start/weft-ingest path,
publication and readback of synthetic fixture bytes. Rule mismatch, replacement,
withdrawal, malformed materials and expiry after a metadata-lock wait retain
their rejection assertions. This Management change was checked with rustfmt and
source inspection only. Generated DTO compilation, Rust contracts, installed
native host, real Chrome authorization and upstream login/entitlement checks
remain separate central evidence.

## Public catalog CLI

The existing `trove` executable also exposes `catalog --workspace ID` through `trove-core::library::Library`. For these commands, `--socket` selects the host's `platform.sock`; existing management commands still use `management.sock`. `catalog init`, `create`, `link`, `get`, `lookup`, `author-works`, `tag-works`, `query`, `issues`, `delete`, `restore`, `unlink` and `restore-edge` use the shared Item API and typed query/schema contracts. No catalog protocol or SQL store is added to Management. See the repository README's public metadata catalog section for inputs and pagination.

People are optional identity groups. Public site identities can author works directly, with role, source and confirmation stored on each independent relation. Private Management Account records and credential material are not catalog records.
