# Trove Browser Helper extension

This directly loadable Manifest V3 extension connects to Trove automatically using
[Chrome Native Messaging](https://developer.chrome.com/docs/extensions/develop/concepts/native-messaging).
Install the user-level `com.everglow.trove.browser` host for this extension ID once.
After Chrome has granted a site's access, Trove requests the exact open page without
copying a connection code or clicking Scan and Send. The popup shows connection
status and supplies Chrome's one-time **Allow this site** gesture. New extension
permissions still require Chrome approval. No npm build is required.

The module service worker keeps one native port and reconnects the transport after
disconnection. It never replays an operation. A persistent random profile UUID
selects this browser profile; it is not a provider account identity. Probe reports
only matching tab/window IDs for an explicit URL. Capture then checks the exact
profile/tab/URL before and after collection. Multiple matches are not guessed.
Missing site permission, a changed tab, expiry or disconnection fails explicitly.
No persistent content script or site-wide network listener is installed.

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
It never receives the consumer token or P06 route endpoint. Captured URLs/cookies
stay in popup memory only. Closing the popup discards unsent or uncertain media
payloads; check host status before capturing again after an unknown media outcome.
The independent sign-in flow below saves only a request reference for receipt lookup.

Scan reads at most 4,096 DOM elements, selecting up to 128 unique direct image,
audio or video URLs and a 200 KiB locator budget. Blob/MSE and playlists are not
complete files and are excluded. The current DOM page title and display labels
are presentation only. Rust computes the stable target IDs. A site-specific
provider is needed for API discovery, signed-link renewal, segmented media or
stable remote task identity.

Sign-in capture is optional and off by default. Enabling it requests the
[cookies API and exact site permission](https://developer.chrome.com/docs/extensions/reference/api/cookies)
under a user gesture. Only Send reads cookies for the page and each selected media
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
its exact permission ranges before **Allow this site**. That actual user gesture
only grants access; it neither collects nor replays the failed request. Start a new
authorization in Trove afterwards. Opening the popup never requests permission.
Ordinary page Probe/List remains independent of credential declarations.

Chrome requires `cookies` and the exact page origin. Cookie capabilities also
request exact parent domains up to the declared cookie root, in both HTTP and
HTTPS schemes: Chrome filters each cookie using its domain and Secure attribute,
even when a non-Secure cookie accompanies an HTTPS page. Collection still uses
the authorized HTTPS page URL and its exact cookie store; these grants do not
send a request or transmit credentials over HTTP. Sibling subdomains and public
suffixes are not requested. Dynamic-header providers also
require optional `webRequest`; the popup displays every requested origin before
the **Allow this site** gesture. Enable the sign-in checkbox for this grant.
The manifest's existing optional HTTP/HTTPS wildcard declarations serve generic
page capture; the code never requests a wildcard grant or all-site access.
Dynamic-header origins below remain exact `https://HOST/*` grants. Alternatives
refer to the selected page, not a simultaneous grant of every alias. Cookie-only
grants include the exact ancestors described above, never wildcard hostnames.

top-frame tab, its page initiator, and the fixed provider API path during this one
authorization. Keep the page open and use the website normally if it has no current
API traffic. No cached header, speculative login request, automatic reload, retry,
POST, arbitrary-origin listener, storage scraping or permission bypass is used.
An unsuccessful response, challenge, cancellation or deadline fails the operation;
all listeners and pending material are removed. A successful request observation
alone does not authenticate the Trove Account.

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
  browser-helper/extension/tests/declarative-credentials.test.mjs
```

These exercise the actual credential module and popup control handlers. The
original media browser contract also serves the collection modules; its assertions and
timeouts are unchanged. The contracts use synthetic data only; passing them does not establish installed
Chrome permissions or upstream authentication.

Version 0.5.0 provides the collector entry points for later automatic refresh.
`NativeSession.credentials()` owns one admitted collection and
`observeSessionRequest()` attaches bounded request listeners during that
operation. A `cookies.onChanged` subscription is not implemented in this version.
Automatic refresh still needs host-owned authorization subscriptions, bounded
change notifications and deduplication before the same credential CAS. Browser
material persistence, a second delivery queue and remote authentication claims
are not part of these entry points.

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

The coordinator's focused V11-R2 interaction contract is separate from the default
Node contract glob, so it cannot launch Chrome during the non-browser checks:

```sh
TROVE_BROWSER_TEST_PACKAGE=$WORKSPACE/trove/apps/web/package.json node --test browser-helper/extension/tests/popup-pending.browser.mjs
```

Run from the V11 worktree after browser execution is authorized. The package path
selects the coordinator's existing Playwright dependency; use the corresponding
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
