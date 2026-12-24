# Browser handoff receiver

Source candidate for a same-machine browser helper. A bounded authenticated HTTP
inbox hands a typed [Capture](../../crates/trove-browser-contract/README.md) to the
Trove host. It performs no download, shell command, DB write, CAS write, remote
submission or automatic retry. Management can embed `Receiver`, observe `next_pending`
and consume `claim`.

The standalone binary binds `127.0.0.1:19281`. Its launch environment requires:

| Name | Meaning |
| --- | --- |
| `TROVE_BROWSER_CAPTURE_TOKEN` | 32–256 printable non-space bytes, delivered only to the extension |
| `TROVE_BROWSER_CONSUMER_TOKEN` | A different host-only token, never delivered to browser pages or the extension |
| `TROVE_BROWSER_EXTENSION_ORIGIN` | Exact `chrome-extension://` origin with its 32-character extension ID |
| `TROVE_BROWSER_AUTHORIZED_UNTIL_MS` | Explicit authorization expiry in Unix milliseconds |

The standalone helper writes one `ready` line to stdout after it has bound the
loopback listener and installed the shutdown handler. A parent must wait for
this signal before submitting a capture.

The receiver stores token digests and ephemeral captures only in memory; logs and
responses do not echo request bodies or authorization. It has no default credential,
config file or persistent inbox. All API responses are `Cache-Control: no-store`.

| Operation | Authentication | Result |
| --- | --- | --- |
| `POST /v1/browser/captures` | Capture bearer, JSON, optional exact extension Origin | 202 CaptureReceipt (volatile acceptance) |
| `POST /v1/browser/captures/{capture_id}/claim` | Consumer bearer, no browser Origin | One Capture, atomically removed from availability |
| `DELETE /v1/browser/captures/{capture_id}` | Capture bearer | Revoke an unclaimed capture; no task cancellation |

Only capture submission and revocation have exact-origin CORS preflight. There is
no permissive CORS or browser-readable claim endpoint. Host callers without Origin
still require the correct bearer. A claim returning 409 has already been consumed
or revoked; losing its response is an unknown handoff, never an automatic retry
authorization. Duplicate submission returns its current receipt, and changed
content under the same ID conflicts. Tombstones prevent retry resurrection.

The same-process host API is:

```rust
pub async fn next_pending(
    &self,
    stop: &CancellationToken,
) -> Result<Option<CaptureReceipt>, Error>;
pub fn seal(&self) -> Result<(), Error>;
```

`next_pending` observes an unclaimed, unrevoked, unexpired receipt from the existing
bounded entries, ordered by acceptance time and then capture ID. It does not take
the Capture or reserve a claim. Repeated observations and concurrent waiters may
see the same receipt; only the existing atomic `claim` permits a business handoff.
Notifications only wake scanners: there is no additional Capture queue or history,
and a receipt accepted before waiting is still visible. Cancelling the supplied
token returns `None`, including when it was already cancelled before the call.
Authorization expiry returns typed `Error::Unauthorized`; an idle waiter has its
own expiry timer and does not depend on an HTTP request or server sweep.

For normal host shutdown, call `seal`, consume/handle the remaining pending receipts,
then stop `serve`. Sealing is idempotent and shares the entries mutex with acceptance:
an accept racing with seal is either admitted before seal or rejected. After seal,
valid authenticated submissions, including duplicate POSTs, receive HTTP 503 with
the fixed error `browser capture inbox is closed` (`Error::Closed`). Already accepted
captures remain claimable/revocable under their original authorization and expiry.
Sealing wakes waiters, and a sealed inbox with no pending receipts returns `None`.
Authorization expiry remains an error during draining; sealing does not extend it.

Limits: 512 KiB capture body, 32 captures/tombstones, five-minute capture lifetime,
eight active TCP connections, 16 KiB HTTP parsing buffer, one request per connection,
30-second total request/response time. Expiry sweeps run once per second. Shutdown
cancels and joins connections and clears the inbox. Resource limits are logical
budgets, not measured total RSS claims.

The API binds loopback only. On Mac, the local Management consumer forwards the typed
Capture over the authenticated product connection to NAS. The NAS host supplies
its own route engine lease and owns task/ingest state. An extension cannot use an Engine's
loopback address from another machine. That product forwarding and weft-ingest execution
belong to the host and are not performed by this receiver.

Central queue: build and run `cargo test --manifest-path browser-helper/receiver/Cargo.toml`.
Tests use real loopback HTTP and synthetic tokens, covering auth, origin, expiry,
idempotency, claim isolation, tombstones, capacity, restart, pending observation and
wakeup, cancellation, competing claims/revocation, and sealed admission/draining.
No Rust tests were run by this source-only worker. The plugin's `helper_uds` additionally
consumes the actual endpoint through a real process and HTTP file transfer.

## Explicit credential refresh

`Receiver::new_credentials(Config, CredentialTarget)` creates an alternative mode
with one fixed browser account/node/session target and its validated collection rule. Config, token validation and
HTTP connection/time budgets are unchanged. The target is supplied by the Rust
host, validates canonical decimal u64 revisions, and expires no later than Config's
authorization. There is no browser-selected account or node. Media operations are
unavailable in credential mode; the original constructor still creates media mode.
The standalone capture binary does not construct a credential target.

| Operation | Authentication | Result |
| --- | --- | --- |
| `GET /v1/browser/credential-target` | Capture bearer and exact extension Origin | Fixed CredentialTarget, with no saved secret |
| `POST /v1/browser/credentials` | Capture bearer, exact extension Origin and JSON | 202 CredentialRefreshReceipt |
| `GET /v1/browser/credentials/{request_id}` | Capture bearer and exact extension Origin | Sanitized current receipt |

These endpoints require Origin, including GET. Preflight permits only each route's
GET or POST with the exact configured Origin. Credential claim is exclusively a
same-process Rust API; there is no browser or native HTTP claim endpoint. All
responses, including errors, remain no-store. Errors never include supplied values.

The request DTO is `CredentialRefresh`, containing the target's exact `rule_ref`
and a bounded list of typed materials. The rule binds provider, artifact and the
validated declaration digest. Each declared field has a source and constraint;
unknown or duplicate material IDs and wrong value kinds are rejected before
claim. Session-capture providers retain their short-lived Capture plus observed secret.
The shared [declaration grammar](../../crates/trove-browser-contract/DECLARATIVE-CREDENTIALS.md)
and [extension README](../extension/README.md#declarative-site-sign-in-050) define
the actual provider bundles and independent Chrome permissions.
The JSON body is at most 32 KiB, Cookie at most 16 KiB and 128 pairs, and UA at
most 1,024 bytes. Required and allowlisted cookie names reject duplicates;
auxiliary duplicates retain browser order. Header controls are rejected.
Timestamps are JavaScript safe integers; the existing
five-minute lifetime and 30-second future-clock tolerance apply. Requests cannot
outlive the fixed target. See [the native wire](../native-protocol.md) for the normal
host-initiated flow without a loopback connection code.

The host uses `next_credentials(&CancellationToken)` to observe Accepted and
`claim_credentials(id, now_ms)` to take the secret once and set Writing under the
same short inbox mutex. No await occurs under that mutex and no receiver worker is
started. Observation may repeat; only claim transfers ownership. Cancelling a waiter
only detaches it. An idle waiter has its own target authorization timer. A consumed
slot returns None from subsequent observation and cannot admit another request.

An accepted ID plus the complete same payload returns its current original receipt,
even after seal or the short request freshness window. Other IDs/payloads conflict.
After claim only a digest and sanitized receipt remain in the slot. A request that
expires before claim loses its secret and records Rejected/DeadlineExceeded; it
does not free the slot. Receipt expiry is target expiry, and receipt queries remain
available until that authorization ends. Sweeping never erases Writing or rewrites
a terminal outcome. There is no persistent receipt ledger.

The host calls `finish_credentials(id, outcome)` once with its actual write result.
Only Writing may become Updated, Rejected, Unconfirmed or Cancelled. Updated must
name exactly the fixed target credential revision plus one as a canonical u64
string. Revision overflow cannot produce Updated. A lost remote ACK is Unconfirmed;
the receiver never infers success from another revision observation. Updated means
the credential write was acknowledged, not that remote authentication succeeded.

Normal credential close is `seal()` → `cancel_pending_credentials()` → await and
finish any claimed write in the existing host owner → stop and await `serve`.
Sealing only closes admission. Cancelling pending records Cancelled only before
claim and leaves Writing untouched. Authorization expiry stops admission/claim and
public queries, but the owner can still finish a claimed write. HTTP cleanup clears
credential state and keeps admission sealed. If transport cleanup happens while
Writing is still owned, it returns an error and preserves that slot; the owner must
join, finish and call clear afterward. HTTP shutdown never substitutes for business
join or silently fabricates a terminal result.

`tests/credentials_loopback.rs` contains real loopback and in-process contract
sources for these boundaries, using synthetic credentials. The original media
`tests/loopback.rs`, including all timeout assertions, remains unchanged. The DTO
contracts live in `crates/trove-browser-contract/tests/credential.rs`. This source
preparation does not execute either contract suite or any Management RPC; the host
integration supplies the actual account binding, CAS write and owned join.

## Host-initiated Chrome capture (macOS / Unix)

`trove-browser-native` is Chrome's framed Native Messaging host. It exposes one
private, same-user UDS per connected profile under `~/.trove/browser-native`.
The extension keeps one profile UUID and connects automatically. The host accepts
only bounded, typed requests; it owns one active operation and up to eight clients,
then waits for the matching extension terminal on cancellation or client loss.
Chrome EOF closes and joins local tasks before the socket/lock is removed. Real
reactor-backed pipe I/O avoids an uncancellable blocking stdin worker.

Each profile's credential watch and complete display status share the sixteen-binding
cap. Management's total configuration cap, including disabled bindings, uses the
same native constant. Control requests and status snapshots remain limited to
32 KiB, and the general native frame limit remains 557,056 bytes. Oversized
snapshots are rejected as a whole; bindings are never paginated or omitted.

`native::Client::credential_tabs(browser_id, rule_ref, collection, expires_at_ms,
stop)` discovers only permitted tab metadata in the explicitly selected profile.
It returns bounded `CredentialTab { tab_id, page_url }` values and uses the same
one-shot cancellation/terminal lifecycle. Account selection and persistent watch
enrollment belong to Management; this bridge never chooses an account or stores
credentials. See [the enrollment contract](../native-protocol.md).

Register a fixed executable outside a build cache once on macOS:

```sh
python3 tools/install_browser_native.py --binary /absolute/runtime/trove-browser-native --extension-id EXACT_EXTENSION_ID
```

The installer writes only the current user's Google Chrome NativeMessagingHosts
manifest, permits exactly that extension origin, and retains the previous known
manifest on an update. It does not edit a Chrome profile or grant site permissions.
Chrome may require approval when loading the extension's nativeMessaging permission;
site access remains an explicit Chrome permission. Linux default registration is
not enabled; the protocol implementation and an explicit registration directory
can be exercised independently. Windows is unsupported.

Trove can list exact URL matches, or scope the probe to an already-known profile:

```sh
trove-browser-bridge --extension-origin chrome-extension://EXTENSION_ID list --page-url https://example.test/page
trove-browser-bridge --extension-origin chrome-extension://EXTENSION_ID list --browser-id PROFILE_UUID --page-url https://example.test/page
```

Both `list` and `capture` require exactly one of `--page-url URL` or
`--page-url-file /private/page.json`. Use the file option for a private page: its
bounded UTF-8 content is one strict JSON string, for example
`"https://example.test/page#show-related"`, not an object or raw URL. The decoded
string is not trimmed or stripped of its fragment; the original Client performs
the same canonical HTTP(S) and deadline checks. It uses the same regular,
same-user, no-follow file reader and 32 KiB input bound as media selection.
Malformed input returns only the fixed native error code, without the URL.
Page-file reads are subject to the synchronous I/O limitation below. There is no
page-stdin option; media-selection stdin remains independently available.

A single observed match can be captured without popup actions:

```sh
trove-browser-bridge --extension-origin chrome-extension://EXTENSION_ID capture --page-url https://example.test/page --output /private/new-capture.json
trove-browser-bridge --extension-origin chrome-extension://EXTENSION_ID capture --page-url-file /private/page.json --media-selection-file /private/selection.json --browser-id PROFILE_UUID --tab-id TAB_ID --output /private/new-capture.json
```

Multiple matches fail instead of selecting another account. Supply the observed
`--browser-id` and `--tab-id` together to choose explicitly. `--include-session` is
off by default; enabling it still requires the browser's existing cookies and site
permissions. `--request-id` and `--expires-at-ms` can pin the operation; the default
window is at most five minutes. There is no repeated clipboard code, manual Scan,
Send, automatic download, account update, publication or retry. Output is
create-new/0600 and contains the existing Capture; stdout contains its sanitized
receipt. A failed output write does not repeat a browser capture.

For one observed media candidate, pass `--media-selection-file /private/selection.json`
or `--media-selection-stdin` with a private pipe/file on stdin. The input is exactly
`{"provider":"site-single-b","url":"https://single-b.example/api/videos/123/original-video-config"}`
(synthetic example), bounded to 32 KiB; the complete native control request also
retains its 32 KiB bound. There is no media-URL argv flag and no selection in stdout
or diagnostics. File input opens one regular, same-user, non-symlink descriptor.
Stdin accepts a redirected regular file or reactor-backed pipe/socket and requires
bounded EOF. Pipe/socket reads observe the same cancellation token and original
deadline. Regular-file open/read (including redirected regular stdin) is synchronous
and size-bounded, not time-bounded: blocking filesystem I/O can delay the signal
watcher and deadline. The Client rechecks cancellation/expiry before dispatch;
regular-file I/O cancellation remains unsupported. No detached input worker is used.
Choose a private source for this secret-bearing input. The selection must uniquely
match the original URL in this capture's own scan and use its Capture provider
without `trove.`. It never picks the first rendition or replaces an unavailable
original with a preview. Selected Capture output must fit the product's 64 KiB
ingress; the original generic multi-media mode retains 512 KiB. See the full
[selection and fragment contract](../native-protocol.md).

Probe/capture page URLs include their canonical fragment, such as `#show-related`;
missing or changed fragments are rejected as a different page binding. Session
headers still use exact network origins and fragment-free cookie locators.
Extension 0.6.17 and its matching native/bridge binaries must be deployed together.

The same-process entry is `native::Client::new(native::Config)`, then
`list(page_url, expires_at_ms, optional_browser_id)` or
`capture(request_id, page_url, expires_at_ms, CaptureOptions, optional_selection, stop)`.
`CaptureOptions { include_session, media_selection: Option<MediaSelection> }` keeps
the media choice separate from the explicit profile/tab `Selection`. Use
`CaptureOptions::default()` for the unselected, session-free path.
Capture returns the original `trove_browser_contract::Capture`. Dropping a local
client does not release the host's active slot before its admitted browser work
has settled. Once its runtime can process the signal (subject to the synchronous
regular-file limitation above), Capture CLI SIGINT/SIGTERM requests cancellation and awaits the result;
no new database, Provider or task owner is introduced.

## Native credential collection

`native::Client::credentials` uses the same private profile socket, explicit
`Selection`, single-operation owner, cancellation/drain and frame bounds as
capture. The request contains the existing `CredentialTarget`, exact page URL,
request ID and deadline. Both the extension and Rust validate provider/origin;
Rust also binds the response to the original session/request/provider and expiry.
There is no native CLI command that dumps credential material to stdout or files.
Management's `trove credential browser` performs the original typed CAS directly.
An installed frontend alone is not proof that the native host or Management update
has been built, installed, saved or authenticated. Central Rust/native and actual
Chrome checks remain required for those separate conclusions.
