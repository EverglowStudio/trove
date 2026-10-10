# Browser handoff receiver

Source candidate for a same-machine browser helper. A bounded authenticated HTTP
inbox hands a typed [Capture](../../crates/trove-browser-contract/README.md) to the
Trove host. It performs no download, shell command, DB write, CAS write, remote
submission or automatic retry. P17 can embed `Receiver`, observe `next_pending`
and consume `claim`.

The standalone binary binds `127.0.0.1:19281`. Its launch environment requires:

| Name | Meaning |
| --- | --- |
| `TROVE_BROWSER_CAPTURE_TOKEN` | 32–256 printable non-space bytes, delivered only to the extension |
| `TROVE_BROWSER_CONSUMER_TOKEN` | A different host-only token, never delivered to browser pages or the extension |
| `TROVE_BROWSER_EXTENSION_ORIGIN` | Exact `chrome-extension://` origin with its 32-character extension ID |
| `TROVE_BROWSER_AUTHORIZED_UNTIL_MS` | Explicit authorization expiry in Unix milliseconds |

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

The API binds loopback only. On Mac, the local P17 consumer forwards the typed
Capture over the authenticated product connection to NAS. The NAS host supplies
its own P06 lease and owns task/ingest state. An extension cannot use an Engine's
loopback address from another machine. That product forwarding and P12 execution
belong to the host and are not performed by this receiver.

Central queue: build and run `cargo test --manifest-path browser-helper/receiver/Cargo.toml`.
Tests use real loopback HTTP and synthetic tokens, covering auth, origin, expiry,
idempotency, claim isolation, tombstones, capacity, restart, pending observation and
wakeup, cancellation, competing claims/revocation, and sealed admission/draining.
No tests were run by this source-only worker. The plugin's `helper_uds` additionally
consumes the actual endpoint through a real process and HTTP file transfer.

## Explicit provider credential refresh

| Operation | Authentication | Result |
| --- | --- | --- |
| `GET /v1/browser/credential-target` | Capture bearer and exact extension Origin | Fixed CredentialTarget, with no saved secret |
| `POST /v1/browser/credentials` | Capture bearer, exact extension Origin and JSON | 202 CredentialRefreshReceipt |
| `GET /v1/browser/credentials/{request_id}` | Capture bearer and exact extension Origin | Sanitized current receipt |

These endpoints require Origin, including GET. Preflight permits only each route's
GET or POST with the exact configured Origin. Credential claim is exclusively a
same-process Rust API; there is no browser or native HTTP claim endpoint. All
responses, including errors, remain no-store. Errors never include supplied values.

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
the credential write was acknowledged, not that remote provider authentication succeeded.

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
