# Browser capture receiver

Source candidate for a same-machine browser helper. A bounded authenticated HTTP
inbox hands a typed [Capture](../../crates/trove-browser-contract/README.md) to the
Trove host. It performs no download, shell command, DB write, CAS write, remote
submission or automatic retry. P17 can embed `Receiver` and consume `claim`.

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

Limits: 512 KiB capture body, 32 captures/tombstones, five-minute capture lifetime,
eight active TCP connections, 16 KiB HTTP parsing buffer, one request per connection,
30-second total request/response time. Expiry sweeps run once per second. Shutdown
cancels and joins connections and clears the inbox. Resource limits are logical
budgets, not measured total RSS claims.

The API binds loopback only. On Mac, the local P17 consumer forwards the typed
Capture over the authenticated product connection to NAS. The NAS host supplies
its own P06 lease and owns task/ingest state. An extension cannot use an Engine's
loopback address from another machine. That product forwarding and P12 execution
are not yet assembled by this stage.

Central queue: build and run `cargo test --manifest-path browser-helper/receiver/Cargo.toml`.
Tests use real loopback HTTP and synthetic tokens, covering auth, origin, expiry,
idempotency, claim isolation, tombstones, capacity and restart. No tests were run
by this source-only worker. The plugin's `helper_uds` additionally consumes the
actual endpoint through a real process and HTTP file transfer.
