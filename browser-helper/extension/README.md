# Trove Browser Helper extension

This directly loadable Manifest V3 extension connects to Trove automatically using
[Chrome Native Messaging](https://developer.chrome.com/docs/extensions/develop/concepts/native-messaging).
Install the user-level `com.everglow.trove.browser` host for this extension ID once.
After Chrome has granted a site's access, Trove requests the exact open page without
copying a connection code or clicking Scan and Send. The popup shows connection
status and supplies Chrome's one-time **Allow all HTTP/HTTPS sites** gesture.
It requests exactly `http://*/*`, `https://*/*`, `cookies` and `webRequest` together;
it does not request `<all_urls>`, file/FTP access or other optional APIs.
New extension permissions still require Chrome approval. No npm build is required.

The module service worker keeps one native port and reconnects the transport after
disconnection. It never replays an operation. A persistent random profile UUID
selects this browser profile; it is not a provider account identity. Probe reports
only matching tab/window IDs for an explicit URL. Capture then checks the exact
profile/tab/URL before and after collection. Multiple matches are not guessed.
Missing site permission, a changed tab, expiry or disconnection fails explicitly.
No persistent content script is installed. Explicit Rust-owned credential watch
bindings may install bounded cookie listeners and scoped request observation as described below.

For an existing selected profile, the Rust owner can discover an unbound account's
already permitted tab through `credential_tabs`. The extension returns only exact
tab IDs and URLs matching the validated declaration, after permission and page
rechecks; it does not read credentials during discovery. Rust establishes a watch
only for one eligible account and one unambiguous tab. Disabled watches, multiple
profiles/accounts/tabs and missing permissions are not silently overridden. No
connection code, Connect, Scan or Send step is needed for this enrollment.

Each profile admits one operation. Cancellation prevents further Chrome API calls
and awaits any call already in progress before completing. A port loss drains the
same chain before reconnecting. IDs/deadlines, request history, frames and tab lists
are bounded; captured content stays in memory. Only the profile UUID is stored in
local storage. The native host validates the original Rust Capture type and writes
CLI captures only to create-new, owner-only outputs. Business identities, routes,
tasks, validation and byte reads remain in Rust. See [the native wire](../native-protocol.md).

Sign-in cookies are off by default. An explicit Trove request can include them only
when the cookies API and that site's permission have already been granted. They are
read from the actual tab's cookie store and only for same-origin URLs. Explicit
account updates now use the same native connection. The manual loopback inbox
remains a separate host API under **Account sign-in updates and manual selections**;
automatic capture does not fall back to it. No background sign-in collection,
download or publication is started merely by opening a page.

## Explicit manual selection

The helper receiver listens at `http://127.0.0.1:19281`. Supply its capture token
as the connection code. The extension keeps it only in
[storage.session](https://developer.chrome.com/docs/extensions/reference/api/storage),
restricted to trusted extension contexts, for up to an hour or browser shutdown.
It never receives the consumer token or route engine route endpoint. Unsent
selections stay in popup memory. Sending first saves the frozen media
request in trusted `storage.session` so reopening the popup can recover it with
the same IDs and bytes. The queue holds at most 32 requests and 64 KiB per request.
Expired request bodies are cleared; an uncertain delete must be resolved before
resending. Browser shutdown clears this session-only queue.
The independent sign-in flow below saves only a request reference for receipt lookup.

Scan reads at most 4,096 DOM elements, selecting up to 128 unique direct image,
audio or video URLs and a 200 KiB locator budget. Blob/MSE and playlists are not
complete files and are excluded. The current DOM page title and display labels
are presentation only. Rust computes the stable target IDs. A site-specific
provider is needed for API discovery, signed-link renewal, segmented media or
stable remote task identity.

Site-specific page adapters live in external provider packs and register with
`page-capture.js` via `registerPageAdapter`. Adapters parse DOM/script text as data
only and never execute page scripts.

Sign-in capture is optional and off by default. Enabling it checks the existing
site/cookies grant; if missing, its user gesture requests the same HTTP/HTTPS and
sign-in permissions described above. Existing access does not prompt again.
Only Send reads cookies for the page and each selected media
URL on the scanned page's exact origin, using that tab's cookie store. Page-session
headers have their own scope for site adapters. Cross-origin media gets
no page cookies. Only unpartitioned cookies are supported; any returned partitioned
cookie is rejected, and a session relying on omitted partitioned state may fail
upstream authentication. No unsolicited collection, cookie persistence,
local/session storage scraping or remote account automation is implemented.

A receipt reports only that the local inbox accepted a five-minute handoff. The
latest validated receipt is shown in a read-only field so a user can pass its
capture and media identifiers to the Trove host with **Copy receipt**. The popup
checks all six typed fields: `version`, `capture_id`, `page_id`, `media_ids`,
`expires_at_ms` and `state`. It contains neither captured URLs, headers nor tokens.
If clipboard access is denied, the receipt remains selectable in the read-only
field for manual copying. It stays only in popup memory; closing the popup or
Disconnect discards it. Starting another Send clears the previous receipt, so an
unconfirmed result cannot display the old acceptance. A confirmed removal updates
its state to `revoked`.
The host must claim it and execute the transfer. Stop sending aborts the HTTP request
but cannot assert that acceptance did not occur. A retry reuses the exact pending
capture ID and payload. An unconfirmed handoff displays its original selected
files and sign-in authorization and changes the action to **Retry original
handoff**. Media, sign-in, scanning and connection controls remain locked, including
after network failure or Stop sending. Retry neither reads cookies again nor
creates a new ID. A validated receipt releases the controls for an explicit new
selection. Remove pending handoff revokes only an unclaimed capture. It never
claims to cancel a task already running on NAS.

## Declarative site sign-in (0.5.0)

The normal flow is host-initiated through the existing native port. Trove selects
an explicit Account, native browser profile, tab and exact HTTPS page URL. The
extension receives that fixed `CredentialTarget`, its `rule_ref`, and its validated
`collection` declaration; account/node/revisions never come from page content.
Provider packages declare collection capabilities and Management binds the
provider, artifact and declaration digest. The extension validates the finite
capabilities and returns that same rule reference with a bounded typed `materials`
list. Context mapping stays in the host and never reaches the extension. Ordinary
new sites need declaration data; new collection capabilities need an extension
update. There is no production provider table or per-provider fallback.

The exact wire grammar lives in the shared [contract](../../crates/trove-browser-contract/DECLARATIVE-CREDENTIALS.md).
The Node fixtures read `plugins/*/browser-credentials.v1.json` directly; they do
not install a second site table in the extension. Optional unavailable sources
are omitted from materials and mapped by the host's declaration. Material IDs
are validated before use in Maps; neither the rule nor page content selects a
browser profile, tab or cookie store.

No connection code, Scan or Send is needed. Reloading the extension reconnects
transport but does not replay a credential update. An updated native host and
Management RPC server are required for the new declarative wire.
The v1 startup hello and existing capture requests are unchanged; installing this
frontend first does not upgrade the native host or Management server.

After a request fails, reopening the popup shows a fixed explanation for the
most recent failure, such as a missing session cookie, unsupported cookie scope
or a Chrome API failure. This status contains no cookie values or page details.
It clears when another request starts or the native connection closes; opening
the popup does not repeat collection. Saving a sign-in still does not prove that
the provider has authenticated it.

Rules and declaration digests do not grant Chrome permissions. A missing grant
ends the native request with `permission_required` before collection. The service
worker keeps only this request's validated non-secret collection plan in memory
until its deadline, another request or disconnection. The popup shows the plan and
its exact collection ranges independently of the broader Chrome grant.
**Allow all HTTP/HTTPS sites** includes both existing optional collection APIs,
`cookies` and `webRequest`, so moving from a cookie provider to a dynamic-header
provider does not require another site grant. The request runs directly in the
click handler, without awaiting a permission lookup first. That user gesture only
grants access; it neither collects nor replays the failed request. Start a new
authorization in Trove afterwards. Opening the popup never requests permission.
The popup uses Chrome's actual `permissions.contains` results and refreshes on
`onAdded`/`onRemoved`. Complete access shows **Already authorized** and disables
repeat approval. A pre-existing site grant is shown as authorized separately from
the optional, still incomplete all-website grant. Manual collection uses existing
required access without requesting it again.
Ordinary page Probe/List remains independent of credential declarations.

Collection still checks `cookies` and the exact page origin. Cookie capabilities
also check exact parent domains up to the declared cookie root, in both HTTP and
HTTPS schemes: Chrome filters each cookie using its domain and Secure attribute,
even when a non-Secure cookie accompanies an HTTPS page. Collection still uses
the authorized HTTPS page URL and its exact cookie store; these grants do not
send a request or transmit credentials over HTTP. Sibling subdomains and public
suffixes are not added to collection scopes. Dynamic-header providers also check
`webRequest` and their exact declared API origins. The broad Chrome grant does not
create account bindings, choose other tabs, widen a declaration or install an
unbounded observer. The original profile/account/tab/rule checks and cancellation
remain in force. Dynamic-header scopes below remain exact `https://HOST/*` checks.
Alternatives refer to the selected page, not simultaneous collection from every
alias. Cookie collection scopes include only the exact ancestors described above.

| Capability | Material shape (all may include actual User-Agent) | Scope requirements |
| --- | --- | --- |
| `cookies_v1` | Required/optional cookies from the selected page and cookie store | Exact page origin (optional subdomain flag); `cookies` |
| `request_headers_v1` | Declared request headers (and cookie values derived from them) | Page origin + exact API origin/path GET scope; `cookies`, `webRequest` |
| `token_identity_v1` | Declared request headers plus bounded identity lookup via a registered collector | Page origin + exact API origin/path GET scope; `cookies`, `webRequest` |
| `session_capture_v1` | Short-lived Capture v1 from the observed request plus declared query fields | Page origin + exact API origin/path GET scope; `cookies`, `webRequest` |

Request-backed providers use the admitted `request_headers_v1` watch described below;
`session_capture_v1` and `token_identity_v1` share that bounded observation pool.
Their native credentials command reads an already completed observation from that
exact account/rule/collection/tab/page/store binding and fails immediately if none
is available; it never waits for a second request. `session_capture_v1` requires the same
request's completed HTTP 200 response and retains the original observation time
for both its Capture and refresh expiry; reading it never renews the five-minute
window. `token_identity_v1` resolves its identity only after reading validated request material;
the resulting account lookup does not trigger collection again for unchanged
request material. The independent direct collection API used by
the explicit loopback flow also retains its scoped one-operation observer when no
watch reader is injected. Native automatic collection never falls back to that API.
All observers accept only a normal GET from the selected top-frame tab, its page
initiator, and the declared API path. Keep the page open and use the website
normally. No speculative login request, automatic reload, POST, arbitrary-origin
listener, storage scraping or permission bypass is used. Unsuccessful responses,
challenges, cancellation and deadlines discard the affected material. A successful
request observation alone does not authenticate the Trove Account.

Response events remain bound to the admitted request ID, document ID, URL, tab, frame and
method. Chrome may omit their initiator; an initiator that is present must still
match the admitted page. Chrome does not order tab updates against request events.
Chrome document IDs are nonzero 32-character hexadecimal tokens, not the
36-character UUIDs used for Trove accounts and bindings. Request and injection
results retain their original document ID strings and must match exactly.
Same-page loading pauses reads while preserving bounded document-specific
observations; the owned read verifies the current top document before and after
collection. Navigation away, permission changes and cancellation discard them.
The popup exposes bounded diagnostics for each admitted watch binding, including
the collection phase and fixed identity/scope checks. A failure from another
binding cannot replace that binding's diagnostic. Diagnostics retain no URL,
request ID, document ID value, header, query value or arbitrary Chrome error;
they do not mark an account saved, synchronized or authenticated.

Provider-specific `token_identity_v1` collectors register via
`registerTokenIdentityCollector` from external provider packs and remain bounded to
typed static parsing and same-page identity lookups without executing remote code.

Context guards and replacement rules in each provider's `browser-credentials.v1.json`
declaration govern which existing context keys must be preserved (such as signing
configuration, pinned origins, or non-browser auth modes) and where updated fields
are written.

Media capture providers (`browser` and registered page adapters) continue using
their original native Capture/session path and do not acquire a long-lived
account-cookie shape. Non-browser session protocols, anonymous/public modes, and
platform local-import remain independent of browser credential collection.

Cookie declarations with `allowed: null` retain auxiliary cookies returned for this
exact page and store, including browser verification state and JSON-valued auxiliary
cookies. Required session values cannot be empty or contain quotes/commas;
`token_values: true` enforces 1–1,024 ASCII letters/digits/underscore/hyphen limits
with unique names. Auxiliary cookies can share a name across scopes;
their values and the order returned by Chrome are preserved without deduplication.
All providers reject partitioned cookies, wrong domain/path/store, controls,
malformed headers and oversized input. Cookie is at most 16 KiB / 128 pairs,
including repeated auxiliary names; User-Agent is at most
1,024 bytes and has no controls. The target tab, permissions and store are rechecked
before handoff. No localStorage/sessionStorage is read for credentials.

The native response carries the bounded `CredentialRefresh` in memory,
with the exact request/session/provider/origin, rule reference and authorization
deadline. Materials use only text or the built-in Capture v1 value; unknown
capabilities, executable/script fields, duplicate scopes or fields, and exceeded
limits are rejected. Collection keeps the 32 KiB, eight-scope, sixteen-field and
five-minute limits. Only
the original Management credential CAS saves it, preserving unrelated context.
No credential file or second store is created. The collector never uses `eval`,
`new Function`, remote module imports or declaration-supplied script injection.
Registered identity collectors are static bundled code, never downloaded behavior.
An update acknowledges storage
only: it does not authenticate the Account.remote_id or establish an entitlement.
Errors contain fixed codes and no session values. Cancellation drains an in-flight
Chrome call; lost replies never authorize automatic resend.

The optional loopback host API uses the same fields and provider validation. Its
popup displays the fixed target before an explicit update. The receiver serves
either media capture or one fixed credential target; a missing target endpoint
does not disable media capture. Requests keep the existing local endpoint, Bearer,
no-store, redirect rejection and 15-second timeout. The manual-flow receipt rules
below apply only to that loopback inbox; native updates use the CLI receipt.

Before the single POST, trusted `chrome.storage.session` saves only
`credentialPending = {request_id, session_id, expires_at_ms, token}`. Here expiry
is the target authorization deadline, so a receipt remains queryable after the
shorter capture window. Cookies, payloads, target labels and receipts are never
persisted by this flow. The reference remains after terminal results or Disconnect
to prevent the same authorization from silently becoming a new update. The next
explicit update to a new authorization session replaces this one bounded record;
browser shutdown discards session storage.

**Check update result** uses only `GET /v1/browser/credentials/<original-id>` and
the original token. Closing/reopening the popup restores that reference without
reading or resending cookies. An earlier session's receipt cannot be queried and
displayed under a newly authorized target's account label. Lost replies, `unconfirmed` writes, missing receipts
and revision changes never trigger another POST, a new ID or an automatic retry.
An unavailable/expired receipt is an unknown result, not evidence that no write
happened. Check Trove and explicitly authorize a new session before another update.
`accepted` and `writing` remain pending; `updated` displays the actual credential
revision and explicitly says that saving does not verify a valid remote login.
`rejected` and `cancelled` require a new authorization as well. No credential copy,
debug, media download or background collection action is added.

Credential operations and pending results share the connection/mode/media locks.
An uncertain media handoff still locks its original selection and sign-in consent,
retries its identical original payload, and cannot be replaced by credential mode.
Closing the popup only detaches observation; Rust owns admission, accepted writes
and shutdown. Chrome permissions, real account capture, Management CAS and remote
authentication still require separate authorized runtime verification.

Pure Node contracts (synthetic Chrome API/DOM adapters, no browser or network):

```sh
node --test --test-reporter=dot \
  browser-helper/extension/tests/protocol.test.mjs \
  browser-helper/extension/tests/credentials.test.mjs \
  browser-helper/extension/tests/popup-credentials.test.mjs \
  browser-helper/extension/tests/native-session.test.mjs \
  browser-helper/extension/tests/native-background.test.mjs \
  browser-helper/extension/tests/native-credentials.test.mjs \
  browser-helper/extension/tests/provider-credentials.test.mjs \
  browser-helper/extension/tests/credential-requests.test.mjs \
  browser-helper/extension/tests/native-permissions.test.mjs \
  browser-helper/extension/tests/credential-cookies.test.mjs \
  browser-helper/extension/tests/credential-observer.test.mjs \
  browser-helper/extension/tests/declarative-credentials.test.mjs \
  browser-helper/extension/tests/credential-watch.test.mjs \
  browser-helper/extension/tests/credential-request-watch.test.mjs \
  browser-helper/extension/tests/credential-capacity.test.mjs
```

These exercise the actual credential module and popup control handlers. The
original media browser contract also serves the collection modules; its assertions and
timeouts are unchanged. The capacity contract reads the eleven public
`plugins/*/browser-credentials.v1.json` declarations with synthetic account/tab
identities, admits eleven and sixteen complete bindings, rejects seventeen, and
reports UTF-8 request/status/snapshot sizes within the unchanged 32 KiB budgets.
No contract reads runtime credentials. Passing these contracts does not establish
installed Chrome permissions or upstream authentication.

## Rust-owned credential change observation (0.6.0)

This source adds invalidation observation to the existing native port. Release and
extension reload must accompany the usable Rust binding/save integration; this
entry point alone does not implement automatic account saving or synchronization.

The public Rust entry is `native::Client::watch_credentials(browser_id, bindings,
expires_at_ms, updates, stop) -> Result<(), native::Error>`. `updates` is a
`tokio::sync::watch::Sender<Option<CredentialWatchSnapshot>>`; it retains only the
latest complete snapshot. The caller owns and awaits the future, cancels it before
replacement, and restores persisted bindings after reconnect. Setup's deadline is
at most five minutes. Once admitted, the local connection owns the subscription
until cancellation or browser EOF. Cancellation waits for the extension terminal
after listener removal; it does not cancel an unrelated media/credential operation.

One subscription per profile contains at most sixteen `CredentialWatchBinding`s:
`{binding_id, account_id, tab_id, page_url, rule_ref, collection}`. Binding/account
IDs must be UUIDs and unique within the subscription; the whole command, including
all rules, is limited to 32 KiB. Account status uses the same sixteen-binding
limit and independently limits the complete status frame to 32 KiB; neither path
truncates bindings to fit. No rule selects a profile or cookie store. Rust
supplies an explicit account/rule binding, and admission uses the original single
Chrome API chain to check exact page permissions, tab and cookie store. Missing
permission terminates setup with `permission_required` and the existing popup
gesture plan. Granting permission alone does not subscribe or retry anything.

The wire command is `{version:1,type:"watch_credentials",request_id,bindings,
expires_at_ms}`. The normal result `{type:"watching"}` releases the operation slot.
Subsequent independent frames are `{version:1,type:"credential_watch",snapshot}`,
where the snapshot is `{request_id,sequence,bindings:[{binding_id,generation,state,
reason}]}`. `state` is `dirty`, `permission_required`, `page_changed` or
`page_not_found`. Reasons are `subscribed`, `cookie_changed`, `request_observed`,
`page_ready`, `permission_changed`, `page_changed`, and `page_closed`.
The normal `cancel` for the subscription ID unregisters listeners and returns the
matching `cancelled` terminal. Rust separates these snapshots from operation
results before routing them; events cannot consume or complete the operation slot.

Every subscription begins dirty, including after browser/worker restart. Cookie
overwrite removal/addition coalesces within 100 ms into one dirty generation;
removal never means deleting an account. Cookie filters use the admitted store,
domain/path and declared finite names. Request-backed collectors install their scoped
`onBeforeSendHeaders`, `onHeadersReceived`, `onCompleted` and `onErrorOccurred`
listeners during watch admission. It retains only selected header/query values
in memory and emit `request_observed` only after the declared request material validates
and the same GET finishes with a complete, unchallenged 2xx response. Initial,
page-ready, cookie and permission events do not trigger Rust request collection.
Derived identity fields from `token_identity_v1` remain subject to the original
complete-material validation after their bounded identity lookup.
An exact-page reload suspends reads, retracts an unsent observation notification
and invalidates in-flight readers. Scoped GETs retain their actual Chrome document
IDs regardless of whether request events arrive before or after tab updates.
They remain bounded and become eligible to notify only after that exact page
completes. A checked `scripting.executeScript` call supplies the current top-frame
document ID and URL at read time; data from other documents is discarded. A second
owned probe after the final store check rejects a document change during collection.
Cleanup from that rejected read preserves a newer document's pending or completed
observation. A different URL, revocation, explicit cancellation or expiry discards
the affected material. Page completion does not extend its original TTL.
Reading an observation does not create a new dirty event. `token_identity_v1`
suppresses repeated notifications for unchanged request material while retaining
each real request's own observation time; changed credentials produce a new
notification. `session_capture_v1` keeps its capture and expiry checks, including
for repeated request material.
All bindings appear in each snapshot, so coalescing never loses which bindings
changed. Generations are transport invalidation counters, not account versions.

The subscription shares a limit of 32 pending observation slots and 256 KiB of retained
UTF-8 data across its at most sixteen bindings. Each binding retains the newest
completed observation per document; additional documents consume those same pending
slots beyond the binding's original one completed slot. Selected header/query values are limited to 32 KiB,
each value to 16 KiB, each request URL to 16 KiB and each request ID to 256 bytes;
the original final-material limits still apply. The shared byte budget accounts
for selected values, pending request URL/ID, document ID and timestamps. Completion discards
the pending URL/ID while conservatively retaining its budget charge until expiry
or replacement. Overflow discards only the contributing binding's ready/pending
material, and cannot fill a slot with a later response from that discarded batch.
Expiry timers release pending and ready data even without a subsequent read.

Observation TTL is exactly 300000 ms from the first accepted header event, never
from completion or collection time. `CredentialWatch.read(command, storeId, document)`
returns a copy of `{headers, query, observed_at_ms, expires_at_ms}` only for the
matching authorized binding and the checked Chrome injection result's document.
Native collection injects that reader into
`collectCredentialMaterials`; its `observationTime` is passed to
`prepareSessionRefresh`, which uses the existing wire `captured_at_ms` and
`expires_at_ms` fields. The response expiry is also capped by target and command
deadlines. Repeated reads within TTL retain the original times; Rust owns durable
deduplication, so merged generations need no second browser request. Missing,
expired or invalidated observations immediately return wire `capture_failed` and
the fixed local diagnostic `credential_observation_unavailable`. There is no
native no-watch waiting path and no new wire message.

Navigation away from the exact bound URL reports `page_changed`; returning to the
same URL reports `page_ready`/dirty. Closing the bound tab reports `page_not_found`.
No new tab/profile is selected automatically. Permission removal immediately
suspends affected listeners' observation; a later grant reports a change but needs
a new Rust subscription to recheck permission/store/tab. Disconnect/close removes
listeners, timers, bindings and retained observations. Invalid responses, page or
store changes, revocation and cancellation clear the affected binding's data and
invalidate an in-flight reader. Late responses cannot repopulate a cleared or
replaced subscription. Cancellation still joins an admitted Chrome API call before
returning its terminal result. Nothing new is persisted in Chrome: neither
bindings nor dirty snapshots nor cookies/headers/context/materials.

Rust reads materials through `Client::credentials`, compares
binding generations around each read, and owns deduplication, account revisions,
private-data persistence and synchronization. Unknown write results remain the
original Rust operation's responsibility; dirty/reconnect never resends a write.
The native real-pipe/UDS source contracts live in
`receiver/src/native/tests/credential_watch.rs`. Synthetic Node/native contracts,
extension reload and actual installed browser behavior are separate validation steps.

Central validation after authorized compilation of the receiver:

```sh
node --test browser-helper/extension/tests/protocol.test.mjs
TROVE_BROWSER_HELPER_BIN=/absolute/path/to/trove-browser-helper node --test browser-helper/extension/tests/helper-loopback.test.mjs
```

The second contract starts the real Rust helper, imports the same JavaScript
envelope/submission functions used by the popup, and exercises the typed receiver
and host-only claim with synthetic loopback URLs. It does not automate Chrome,
collect cookies, prove extension permissions or download a fixture. The separate
Rust helper/UDS contract covers actual bytes. No dependency installation is needed.

The focused pending-popup interaction contract is separate from the default
Node contract glob, so it cannot launch Chrome during the non-browser checks:

```sh
cargo build --locked --manifest-path browser-helper/receiver/Cargo.toml --bin trove-browser-native
TROVE_BROWSER_NATIVE_BIN="$PWD/browser-helper/receiver/target/debug/trove-browser-native" \
TROVE_BROWSER_TEST_PACKAGE="$PWD/apps/web/package.json" node --test browser-helper/extension/tests/popup-pending.browser.mjs
```

Run from the Trove repository root. The package path selects the existing
Playwright dependency from `apps/web`; use the corresponding
absolute path on another host. The test requires already installed Chrome and
creates a fresh temporary automation profile. It serves the actual popup HTML and
modules on loopback and drives real DOM controls with synthetic Chrome API and
helper response adapters. Both network failure and Stop sending must lock the
original cookie authorization and media selection, reject conflicting edits,
resend identical payload bytes on explicit retry, and allow a new cookie-free
selection only after a definite receipt. It uses only a synthetic cookie and
does not prove real extension permissions or helper/NAS completion. This worker
has not executed it.

For the separately authorized real-browser check, `node
browser-helper/extension/fixtures/server.mjs` serves a public synthetic page and
SVG at `http://127.0.0.1:19282/page`, with HEAD/strong ETag/Range support. The
`/page-session` link sets only a clearly synthetic HttpOnly cookie. This lets the
coordinator verify extension gestures, optional cookie scope and the typed receipt
without visiting a private account. The source worker did not start this fixture.

Actual extension loading, optional permission prompts, current Chrome behavior,
authorized account capture, Mac-to-NAS forwarding and real NAS downloads remain
central verification. The credential implementation was checked with pure Node
contracts; no browser, real cookie or upstream authentication was exercised.

## Native transport contracts

`node --test browser-helper/extension/tests/native-session.test.mjs browser-helper/extension/tests/native-background.test.mjs browser-helper/extension/tests/native-credentials.test.mjs`
executes the actual native session and worker modules with synthetic Chrome API
adapters. It covers exact-page selection, default cookie exclusion, same-store
cookie scope, permission revocation, deadlines, duplicates, bounds, cancellation
and disconnect drain, and reconnect without replay. These contracts do not prove
Chrome permission UI or the installed native host. Run the separate real Chrome
and native process contracts before claiming the installed flow works.

## Local development reload hook

`dev-reload.js` registers a minimal `chrome.runtime.onMessageExternal` listener
only for unpacked local checkouts without `update_url`. It accepts `dev_probe`
and `dev_reload` strictly from the workspace reloader extension ID, requires no
additional manifest permissions, and stays inactive in packaged distributions.


## Imported items

On supported HTTPS pages with site access, a green check in the lower right
marks a work with at least one published primary file. The toolbar also marks
the current detail page. The popup marks individual media only when the same
work and media identity match. Its selection control is separate. This works
for historical imports regardless of which client submitted them.

The native host consults the synchronized local Catalog for the selected target.
A missing check can mean the replica is catching up, the page is unsupported or
a historical record has no stable identity. It does not establish that a file
is absent. Only batch positions reach the isolated page script. See
[registration and lookup](../native-protocol.md#published-import-evidence).
