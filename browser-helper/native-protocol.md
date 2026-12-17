# Host-initiated browser handoff

Chrome Native Messaging authenticates the installed extension through the native
host manifest's exact `allowed_origins`. The native host is a byte/operation bridge,
not a provider, task engine or database owner. Each Chrome profile stores one random
UUID in extension local storage. A connected native host exposes that profile's
UUID-named Unix socket in a private, same-user Trove directory. The profile UUID is
an address, not a remote account identity. Duplicate live profile UUIDs fail.

Trove probes an explicitly supplied page URL, chooses an observed browser UUID and
tab ID, then requests one capture from that same tab and URL. It never chooses a
different profile or page on failure. Probe returns IDs only; it does not scan DOM,
read cookies or fetch a page. A caller must handle multiple matching profiles/tabs
explicitly. The CLI can capture automatically when the exact URL has one observed
match, or use an explicit browser/tab pair. No site-specific URL bypass is added.

First credential watches can use `credential_tabs` within one already selected
profile. It discovers exact HTTPS tab URLs allowed by the registered collection,
with the required Chrome permissions already granted. It reads tab metadata only,
never cookies, page contents or network responses, and never requests permission.
The result is `{ "type": "credential_tabs", "tabs": [{ "tab_id": 7,
"page_url": "https://site.example/account" }] }`; it is bounded to 128 candidates
and 32 KiB. Before enumeration and again before returning, all declared page
origins (including declared subdomains) must be observable through existing host
permissions; Chrome can otherwise hide ungranted tab URLs. Missing permission or
an oversized result fails the complete request;
the caller cannot infer a unique match from a truncated list. The existing
one-shot cancellation and terminal/EOF ownership apply alongside a live watch.

Management enrolls only a unique enabled Account for its provider, with no existing
watch (including disabled entries), in the unique profile established by enabled
local bindings. It requires exactly one discovered tab and rechecks the complete
bounded Account/binding snapshot and current registration before committing.
Zero or multiple profiles/accounts/tabs never trigger a guessed enrollment.
Pending candidates are revisited one at a time every 30 seconds by the original
owner; each metadata discovery has a five-second setup deadline. Account sets
beyond the existing 128-record page bound are not partially enrolled. Existing
watches retain their original capture/CAS, permission and close behavior.

All frames contain UTF-8 JSON preceded by a native-endian u32 byte length, as in
Chrome Native Messaging (little endian on the supported macOS/Linux targets).
Control requests are at most 32 KiB; every other frame is at most 557,056 bytes.
The existing Capture body limit remains 512 KiB. Every object below rejects unknown
fields. UUIDs use canonical lowercase hyphenated spelling; IDs/timestamps must also
be JavaScript safe integers. At most eight native profiles and eight connecting
clients are observed. A profile admits only one operation at a time; busy requests
fail without replacing, queuing or retrying the admitted operation.

The extension sends exactly one initial frame:

```json
{"version":1,"type":"hello","browser_id":"<uuid>"}
```

Trove's local client sends one of these requests through its selected native host:

```json
{"version":1,"type":"probe","request_id":"<uuid>","page_url":"<http(s) URL>","expires_at_ms":0}
{"version":1,"type":"capture","request_id":"<uuid>","page_url":"<http(s) URL>","tab_id":0,"include_session":false,"expires_at_ms":0}
{"version":1,"type":"capture","request_id":"<uuid>","page_url":"<full canonical http(s) URL>","tab_id":0,"include_session":true,"media_selection":{"provider":"site-single-b","url":"https://single-b.example/api/videos/123/original-video-config"},"expires_at_ms":0}
{"version":1,"type":"credentials","request_id":"<uuid>","page_url":"<exact HTTPS URL>","tab_id":0,"target":"<existing CredentialTarget object>","expires_at_ms":0}
{"version":1,"type":"credential_tabs","request_id":"<uuid>","rule_ref":"<existing RuleRef object>","collection":"<existing CollectionRule object>","expires_at_ms":0}
{"version":1,"type":"cancel","request_id":"<original uuid>"}
```

The expiry is an actual future authorization deadline, at most five minutes away;
zero above is only a shape placeholder. URLs prohibit userinfo and are bounded by
the existing 16 KiB UTF-8 locator limit. Probe and capture require the **full canonical
HTTP(S) browser URL, including its fragment**. The requested URL, tab URL, one
top-frame scan URL and returned Capture page URL must match exactly. A different
or missing fragment is a different operation binding; the extension does not strip
it or invent another detail page. Fragment-addressed page adapters remain bound to
their full URL; the corresponding Rust provider validates that identity and derives
the network URL.
Network header scopes, Referer and cookie requests remain fragment-free. Credential
operations, tab discovery and watch bindings retain their original strict URL rules.

An absent/null `media_selection` retains the original bounded multi-media path.
The optional selection is exactly `{ "provider": "<Capture provider>", "url":
"<original candidate URL>" }`; unknown fields and malformed provider identifiers are
rejected (`[A-Za-z0-9._-]{1,64}`, with `browser` for the generic DOM scanner and
registered page-adapter identifiers supplied by external provider packs). The
candidate URL is canonical HTTP(S), without userinfo or a fragment.
The caller must first observe its choice in the actual page. During this capture,
the scanner's provider must match and **exactly one original candidate** must have
that URL. Zero/duplicate matches fail before headers are read, even if duplicated
candidates have different source keys. This selects neither a quality label nor an
array index, and never substitutes a changed signed URL or preview for an original.
Multi-variant and grouped-host page adapters use the same exact URL rule and retain
the scanned source key through their prepare adapters. No scan session or new RPC is
created. Only the page and selected media receive header collection, using the
original tab, permission, cookie-store and owned cancellation checks.

The top-frame scan must supply Chrome's actual valid `InjectionResult.documentId`.
Before header collection, before each page/media header item, after each Cookie
read and before returning the Capture, the same owned chain checks the current
top-frame href/document ID, exact tab/URL, permission and original unique cookie
store (when session headers are enabled). A same-URL reload is not the same
document; a missing/invalid document ID or an observed scope change fails without
rescanning, choosing another candidate or reading the next item's material.
These are checked observations across Chrome API awaits, not an atomic browser
snapshot: an A→B→A transition entirely between observations cannot be ruled out.
Once a mismatch is observed, a later return to A cannot revive the request.

Selected Capture bodies are also limited to **64 KiB serialized JSON**, matching
Management's CapturedFileInput ingress. Both Rust reply validators require the same
provider, exactly one original media URL, full page, request ID, valid time, original
deadline and existing header authorization/scope rules. The body is never trimmed
or assigned fresh timestamps. This does not reserve space for a future route:
Management rechecks its separate 64 KiB encoded context limit with the real lease.
Unselected Capture bodies retain their original 512 KiB limit. A successful reply
is one of:

```json
{"version":1,"type":"result","request_id":"<uuid>","result":{"type":"tabs","tabs":[{"id":0,"window_id":0}]}}
{"version":1,"type":"result","request_id":"<uuid>","result":{"type":"capture","capture":"<existing typed Capture object>"}}
{"version":1,"type":"result","request_id":"<uuid>","result":{"type":"credentials","refresh":"<existing CredentialRefresh object>"}}
{"version":1,"type":"result","request_id":"<uuid>","result":{"type":"error","code":"permission_required"}}
```

`capture` is the existing Capture object, not a string or new DTO. Its capture ID
equals the request ID; its expiry cannot exceed the request's original deadline.
Rust validates the complete Capture, expected page/tab operation and deadline before
returning it. Result error codes are exactly `invalid_request`, `permission_required`,
`page_not_found`, `page_changed`, `no_media`, `unsupported_page`, `capture_failed`,
`cancelled`, `busy`, `disconnected`, `protocol`, `expired`, and
`resource_exhausted`. No page data, error
message, cookie or arbitrary exception text is included in errors.

The native host's socket handshake identifies its fixed extension origin and browser
UUID to local clients. This local handshake is not forwarded as a browser request.
Local clients must check private directory/socket ownership and the configured
extension origin. The installer registers a fixed absolute native binary and exact
extension allowlist in Chrome's user-level native messaging host directory.

Only granted site permissions permit background inspection. `activeTab` is not
treated as a fresh gesture. `include_session` defaults to false and requires existing
cookies plus exact-site permission when true. Missing permission is a terminal typed
result, not a reason to read another profile or silently request broader permissions.
The popup may provide Chrome's one-time permission gesture. No capture automatically
replays after permission changes, port loss, browser restart or unknown outcomes.

The service worker owns the accepted Chrome API chain. Cancellation marks that chain,
awaits its in-flight calls, prevents subsequent reads/acceptance, and replies only
after it settles. A native client disconnect requests cancellation but does not clear
the host's busy slot before the matching terminal reply. Browser EOF shuts down and
joins the bridge's local work. No non-cancellable background stdin reader is used.
CLI selection pipe/socket input is reactor-backed and observes cancellation and
the original deadline while awaiting bounded EOF. Regular-file input, including
redirected regular stdin, is synchronous and size-bounded; open/read blocking time
is not bounded by the reactor deadline. The Client rechecks expiry/cancellation
before dispatch. There is no regular-file I/O cancellation guarantee.
Trove receives only an in-memory Capture; a CLI output uses create-new, mode 0600 and
prints only its sanitized receipt. No secret or pending Capture is written to Chrome
storage. This protocol does not automatically update credentials, download, publish,
retry business work or extend an authorization window.


## Explicit account sign-in update

`target` and `refresh` above are typed objects, not strings. Credentials always
require an explicit profile/tab pair plus exact HTTPS page, existing exact-site
permission and Chrome `cookies` permission. Cookie providers read the selected
page/store only. Request-backed capabilities (`request_headers_v1`, `token_identity_v1`,
and `session_capture_v1`) additionally require
optional `webRequest` and the exact page/API grants in the
[extension mapping](extension/README.md#declarative-site-sign-in-050). An observer exists
only during this authorized operation, restricted to the selected top-frame tab,
page initiator and fixed API GET path; cancellation/expiry removes it. Providers
using `token_identity_v1` also supply a registered identity collector for their
bounded frontend key and current-user lookup. No
browser storage, arbitrary request body or alternative login path is read.

`CredentialTarget` binds version, session/provider, Account ID/label/remote ID,
node ID, canonical decimal account/credential revisions, expiry, and a validated
`collection` with `rule_ref: {provider,artifact,declaration_digest}`. The
`CredentialRefresh` response carries that same rule reference, exact origin,
request/session/provider, capture/expiry timestamps and finite typed `materials`.
Each material has a declared ID and either a text value or the original CaptureV1.
The complete declaration and its context mapping remain in Management; only the
collection plan reaches Chrome. Unknown capabilities, fields, material IDs and
executable rules are rejected. The [shared grammar](../crates/trove-browser-contract/DECLARATIVE-CREDENTIALS.md)
defines the exact wire, provider bundles and limits. Rust validates the 32 KiB
envelope and exact original target/request/deadline before returning material.
Target metadata does not assert that the browser is authenticated as remote_id.

`native::Client::credentials` returns this material in memory to Management's
explicit update, which rechecks both revisions and writes the original credential
store once. The sanitized CLI receipt keeps `authenticated:false`. An unknown
write result is never retried automatically. Ctrl-C/SIGTERM drains native collection
and any dispatched Management write. Nothing is collected merely on extension
reload; reload only restores the native connection.

Extension 0.5.0 keeps hello/probe/capture/cancel unchanged and replaces the fixed
credential variants with declarations and typed materials. There is no legacy
credential fallback. Install matching native host and Management products before
reloading the frontend. Automatic session-change collection and account-private
multi-device synchronization are separate capabilities, not supplied by this wire.

## Account display status

`native::Client::publish_credential_status(browser_id, updates, stop)` publishes a
latest-only `CredentialStatusSnapshot` through the same profile socket and native
port. It has no capture capability and never occupies the pending operation slot
or the credential-watch lease. The existing `AutomaticSession` owns and joins
this finite connection alongside its watchers. It reads Account metadata and
private progress in the original Store transaction after original Owner wakes;
collection transitions update the view without resubscribing the browser. Host
close first drains accepted captures/writes and listeners, then clears and joins
display connections before closing its transports and Management.

The native-to-extension frame is defined by
[`CredentialStatusFrame`](receiver/src/native/credential_status.rs). Every object
rejects unknown fields. All listed nullable fields are emitted as JSON null when
absent. There is no extension response to this frame:

```json
{
  "version": 1, "type": "credential_status",
  "browser_id": "<profile uuid>", "host_instance_id": "<publication uuid>",
  "sequence": 1, "issued_at_ms": 0, "expires_at_ms": 30000,
  "host_state": "live", "failure": null,
  "bindings": [{
    "binding_id": "<uuid>", "binding_revision": "1",
    "account_id": "<uuid>", "account_revision": "1",
    "provider": "trove.gamma", "label": "Explicit local label",
    "enabled": true, "tab_id": 7, "collection": "saved", "collection_error": null,
    "saved": true, "credential_revision": "1", "phase": "ready", "sync": "pending",
    "members": [{
      "peer_id": "<node component>", "delivery": "pending",
      "current_phase": "ready", "confirmed_revision": null
    }],
    "site_authentication": "unverified"
  }]
}
```

Zero timestamps above illustrate shape only. The full serialized frame is at most
32 KiB, with at most eight distinct binding/account pairs and 64 distinct members
per binding. Revisions are canonical decimal strings in `0..=i64::MAX`; binding
and Account revisions are positive. UUIDs use the existing canonical spelling;
tab IDs/timestamps and positive sequence numbers are JavaScript safe integers.
Provider is nonempty UTF-8 at most 128 bytes, label at most 1024 bytes. Peer IDs
are 1–128 ASCII alphanumeric, underscore, dot or hyphen characters. If the complete
projection exceeds the envelope, Rust sends an empty `unavailable` frame with
`failure: "resource_exhausted"`; it never silently omits accounts or members.

| Field | Exact values and meaning |
| --- | --- |
| `host_state` | `live`, `closed`, `unavailable`; non-live frames have no bindings |
| `failure`, `collection_error` | null or the existing `CredentialRefreshCode`; a live frame has null `failure` |
| `collection` | `disabled`, `starting`, `observing`, `collecting`, `writing`, `saved`, `conflict`, `deleted`, `bootstrapping`, `permission_required`, `page_changed`, `page_not_found`, `unavailable`, `retry_waiting`, `rejected`, `unconfirmed`, `closed` |
| `phase`, member `current_phase` | `missing`, `ready`, `conflict`, `deleted`, `bootstrapping`; both describe the same **local** current state, never an inferred remote phase |
| `saved` | True exactly when the local private projection is `ready` |
| `sync` | Original Store aggregate: `local_only`, `pending`, `synchronized`, `bootstrapping`, `permission_denied` |
| member `delivery` | Original Store progress: `pending`, `confirmed`, `denied`, `bootstrapping` |
| `confirmed_revision` | Non-null only for `confirmed`, exactly equal to the current `credential_revision`; Store must match the current publication epoch, position and digest |
| `site_authentication` | `unverified`; there is no versioned website authentication observation in this path |

Saved receipts, open native connections, pipe flushes and counts never imply member
ACK or website authentication. Context, materials, cookies, request bodies, tokens,
private clocks/digests, remote account identity and page URL are absent. Labels and
identities come only from the current explicit local binding's Account. JavaScript
renders these facts; it performs no sync or authentication inference and stores no
status persistently.

A native port starts with empty `unavailable`. Each admitted publication connection
has a fresh instance UUID, strictly increasing sequence and a 10-second heartbeat;
every frame expires exactly 30 seconds after issue. The native host admits one
publisher per profile: a competing UDS owner receives `busy`, changing instance on
an admitted connection or replaying its sequence is rejected. Only that owner's
termination can clear its view. The original FIFO native writer orders its empty
terminal frame before any replacement publisher's first frame, so an old owner
cannot interleave status after a new instance. Unexpected publication EOF emits
empty `unavailable`; normal close emits empty `closed`. Invalid, expired, wrong
profile, stale sequence and native port loss clear the extension's old cards.
Expiry clearing is presentation freshness, not a change to durable business state.

The UDS-only response is `{host_instance_id, sequence, error}` with `error` null or
an existing native error code. It acknowledges the actual native pipe flush, not
browser acceptance, a credential write or a member receipt. It is never forwarded
to the extension. Cancel and await the publishing future; display reconnect uses
only the latest non-secret projection and never replays business payloads.

## Multi-node bridge state and interactive extension RPCs

Alongside the existing host-initiated operations and credential status stream,
the native host supports a multi-node bridge channel that never occupies the
legacy `pending` or `watch_credentials` slots:

- **Host-to-extension state stream (`bridge_state`)**: Published over the same
  profile UDS by `native::Client::publish_bridge_state(browser_id, updates, stop)`
  (32 KiB ceiling, 30s freshness, 10s heartbeat). Carries paired nodes (local +
  paired remotes with online status, scheduler capability, optional
  `scheduled_workspace_id`, route modes, plugin capabilities including
  per-provider `route_ready` / `route_unavailable_reason` / `can_schedule`,
  ready accounts including `enabled` / `credential_phase`), active/recent jobs
  (with progress/speed/retry/cancel and optional local `date-type` Finder path),
  and independently remembered preferences (`capture_target_node_id` for
  local/remote one-time captures; `subscription_target_node_id` for eligible
  remote nodes only).
- **Extension-to-host requests (`bridge_request` / `bridge_response`)**:
  Bounded typed actions (`get_bridge_state`, `set_target_preferences`,
  `capture_step`, `submit_capture`, `get_job`, `compare_receipts`,
  `check_catalog_dedup`, `check_imports`, `job_action`, `locate_local_item`,
  `query_subscription`, `create_subscription`, `update_subscription`,
  `external_operation`).
  Preferences are persisted locally in `0600` JSON (`bridge-preferences.json`);
  subscription requests carry `initial_window` (`"current_month" |
  "current_year" | {"since":"<rfc3339>"} | "all" | "head_only"`), optional
  `video_quality` (`"all" | "best"`), and canonical decimal string
  `expected_revision`, and evaluate strict remote eligibility (`no_remote_node`,
  `local_only`, `offline`, `missing_scheduler`, `missing_plugin`,
  `missing_route`, `no_ready_account`, `ambiguous_account`) before forwarding to
  an attached UDS controller (`native::Client::serve_bridge_requests`).

### Capture checkpoints

The native host handles `capture_step` locally. Its input is one optional
checkpoint and a typed event. A `prepare` event describes the selected groups
and popup ordinals. The returned `capture_decision` binds a request ID,
ordered command IDs and a digest of the capture ID to the target node.
The extension saves the checkpoint in browser session storage before sending
`submit_capture`. Only a `dispatch` decision permits that send. Checkpoints
contain no capture bodies. Each batch has at most two groups of 128 items.

After a disconnect the extension restores the checkpoint without resending.
A `report` must match the original request, node, capture and ordered commands.
For an unknown result, `reconcile` takes read-only `get_job` outcomes for the
outstanding command IDs. An explicit `acknowledge` after checking permits a new
batch and retains the old record. Neither step can start a job. The separate
`compare_receipts` action orders display updates for the same scoped import.
It uses only revision and outcome fields and cannot initiate an operation.

The executable contract test runs with an isolated native directory and
Node.js from the receiver workspace via `cargo test --locked --test capture_extension`.

### External operation selection

A V1 `external_operation` request with `op: "select"` requires three explicit
format pairs. Each name is nonempty and bounded to 128 bytes. Each version is 1.

| Name | Version | Used for |
| --- | --- | --- |
| `source_format_name` | `source_format_version` | Source bytes and binding state |
| `selection_format_name` | `selection_format_version` | Execution selection and selected material |
| `selected_ref_format_name` | `selected_ref_format_version` | Binding identity, operation key and selected reference |

The target Management service checks the executor's descriptor during
`InspectSession` and `SelectOperation`. The bridge requires an authenticated
session for the configured remote account and retains the producing provider,
source and account on the selected material. Selection requires no account
inventory access or descriptor in plugin manifest metadata.


## Published import evidence

The native host answers `check_imports` locally. Its action contains
`target_node_id`, the namespaced `provider`, and up to 32 `probes`. Each probe
contains `work_id`, an optional canonical HTTPS `source_url`, and `media_ids`
(128 total). The source URL must have no query, fragment or credentials. It is
an exact lookup key scoped to the provider and is never fetched. A work ID,
when present, takes precedence. The result is `import_status` with one entry
per probe in order. Each has an `imported` boolean and a list of matched
zero-based `media` positions. A work match alone does not imply a complete set.

The default macOS registration uses the Trove mount LaunchAgent. A custom
installation may pass `--launch-agent /absolute/path/to/mount.plist` to
`tools/install_browser_native.py`. The installer verifies the local mount node,
workspace and extension origin, and binds only configured synchronized peers.
The host reads this user-only binding from `~/.trove/browser-native.catalog.json`
beside the native socket directory. It contains the extension origin, local node
ID, allowed remote node IDs, workspace ID and absolute platform socket path.
The extension cannot override them. Keep the binding private (0600), and reload
the extension after registration. An unbound, offline or changed target returns
`host_unavailable`. It does not trigger downloads or switch capture targets.
