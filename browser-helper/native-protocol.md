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
{"version":1,"type":"credentials","request_id":"<uuid>","page_url":"<exact HTTPS URL>","tab_id":0,"target":"<existing CredentialTarget object>","expires_at_ms":0}
{"version":1,"type":"cancel","request_id":"<original uuid>"}
```

The expiry is an actual future authorization deadline, at most five minutes away;
zero above is only a shape placeholder. URLs prohibit credentials/fragments and are
bounded by the existing 16 KiB locator limit. Capture selects all the bounded media
entries from the explicitly requested page; the host still owns subsequent item
selection and publication. A successful native reply is one of:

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
Trove receives only an in-memory Capture; a CLI output uses create-new, mode 0600 and
prints only its sanitized receipt. No secret or pending Capture is written to Chrome
storage. This protocol does not automatically update credentials, download, publish,
retry business work or extend an authorization window.

## Explicit account sign-in update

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
