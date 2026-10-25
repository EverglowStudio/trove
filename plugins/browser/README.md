# Browser file provider

The standalone SDK, host and route dependencies are fixed to Weft
`8c44a61b142313acea566773064422a68c173194` in the manifest and lockfile.
Historical validation of `1509fae2c9aaaaea6d335ad0123052a4b4eea78c` passed
1 unit, 2 real UDS and 10 HTTP contracts plus strict all-target
Clippy on 2026-10-09. Existing Capture product evidence retains its original
binary and runtime scope; this dependency update does not repeat that run.

`trove-plugin-browser` is a standalone Unix Connect process using the plugin SDK implementing
discover, resolve and read. It depends on the public SDK and route DTO, never a
product DB, CAS, read model, shell runner or ingest implementation. A successful
stream is transport success; weft-ingest/Management/FileHost publication is a separate integration.

The frozen [handoff contract](../../crates/trove-browser-contract/README.md) defines
Capture, identities, ephemeral headers, receiver semantics and host responsibilities.
`BrowserContext { version: 1, capture, route: weft_route_client::RouteLease }` is
serialized into per-call SDK `context`. Each call validates route structure,
plugin/request/attempt binding and capture expiry. The route engine's string lease ID and
plugin SDK's numeric invocation lease ID are different. The host must cancel the SDK
invocation on task cancellation or route engine Acquire revoked/EOF/error, retain Acquire
until transport closes, then Release and await the Engine reap ACK.

`BrowserPlugin::new(artifact)` has plugin ID `trove.browser`.
`BrowserPlugin::for_provider(namespace, artifact)` lets Rust site adapters reuse
the file transfer path once they have validated their own canonical source keys.
The generic extension does not supply those keys. The public `BrowserHttp` keeps
one immutable route per call and offers bounded GET/HEAD. `BrowserResponse::chunk`
enforces cancellation, expiry and a 256 KiB chunk size without exposing a raw body.
Site-specific page/API parsing and remote-job state remain their stages.

For a site adapter consuming an already admitted account, `validate_stored_capture`
and `BrowserContext::validate_stored` use `Capture::validate_structure` and check
future skew against the real clock, without changing either timestamp.
`BrowserPlugin::{resolve_with_media_expiry, read_with_media_expiry}` take a typed
BrowserContext and the site's actual signed-link expiry. These Rust-only methods
reuse the original probe and range/body implementation, with the same route and
cancellation checks. Expiry remains fixed across redirects and chunks; a link
expiry reports that the file must be resolved again, not that the account expired.
There is no serialized liveness override. Ordinary Plugin calls and the capture
receiver retain live capture admission. The new adapter contracts remain pending
central execution and require a newly fixed artifact for affected consumers.

Discovery uses the captured `page_id`, an opaque cursor bound to the exact capture
and page size, and at most 128 records. Each returned target is probed via HEAD.
Resolve identifies a captured media ID and requires HTTP 200, Content-Length and
a strong ETag. Target version binds the normalized final response URI digest,
ETag digest and length, with no raw ETag, signed locator or credential persisted
in metadata. Read re-probes that same target, sends exact `Range` and `If-Match`,
requires the same final resource and matching 206/Content-Range/ETag, and rejects
changed versions, compressed, short or excessive byte streams. A redirect to a
different final URI is rejected even if its ETag and length match; redirects that
retain the final resource remain supported. Empty
and zero-length reads still validate the pin. Frames are at most 256 KiB and lazy;
the unchanged SDK supplies eight-frame credits and cancellation fencing.

The HTTP implementation uses the actual `wreq = 6.0.0-rc.29` and
`wreq-util = 3.0.0-rc.13` Chrome136 emulation APIs, inspected in local registry
sources and the old file-store browser transport. Emulation is TLS/HTTP2
configuration, not a claim of browser parity or successful site authentication.
Policy is set **after** emulation: no environment/system proxy, no automatic
response retry/redirect/referrer/decompression, 15-second connect and 30-second read wait,
no retained idle connections by default. Direct is explicit; Mixed uses only the issued
loopback HTTP proxy. `NO_PROXY` cannot bypass it, and failure never falls back.
Manual redirects have at most five hops, reject non-HTTP(S)/userinfo/TLS downgrade,
and permanently strip all captured headers after the first origin change. Range
and Rust-owned validators remain. Target TLS verification stays enabled.

Media providers can explicitly use `BrowserHttp::new_pooled` for one immutable
Capture/RouteLease/Call. Its wreq pool retains at most two idle connections per
pool key, eight keys and a 15-second idle timeout. These pool bounds do not limit
active requests; each site's owned staging job separately limits concurrency.
Responses and site workers must be drained, then `BrowserHttp::close().await`
must finish before the host releases the route. A call-local wreq executor tracks
the pool's losing background dials, protocol drivers and idle reaper. It observes
Call cancellation and expiry; close stops admission, cancels this transport and
waits for every accepted task's destructor. Background panic is retained as a
typed close error. Drop requests cancellation but is not an awaited barrier.
HTTP message EOF can keep a socket idle until that transport is closed;
it does not prove TCP EOF or an Engine reap ACK. There is no cross-call client,
credential cache, retry after a partial response, or change to Capture expiry.
The dependency may acquire another connection for a request that has not begun
serialization; this does not replay a response or append a second body.

The generic file path has no provider producer task or queue. Dropping its
call/body releases the wreq response and client; SDK Cancel awaits provider
future/stream drop. Pooled site adapters additionally await the executor barrier
above. Real-socket cancellation tests check peer closure. These local checks do
not establish Engine cleanup; only the host's route engine Release ACK provides that.

Supported: complete HTTP(S) files with HEAD, a strong ETag and exact byte ranges;
bounded captured-file discovery; same-source recapture; site-validated stable
keys; explicit route transport. Unsupported requests fail instead of reporting
synthetic completion. HLS/DASH, blob/MSE, DRM, endpoints without reliable validators,
browser-bound authentication, remote commands, persistent job recovery and NAS
publication are not implemented here. Generic signed URL renewal changes identity;
site adapters must resolve their stable keys and verify versions.

## Central validation and integration

Run from the Trove repository root with `CARGO_BUILD_JOBS=2` and
`CARGO_INCREMENTAL=0`; do not share a target cache with a concurrent build. Set `TROVE_BROWSER_ARTIFACT` to the immutable candidate identity for both
the binary and process tests:

```sh
cargo test --manifest-path crates/trove-browser-contract/Cargo.toml
cargo test --manifest-path browser-helper/receiver/Cargo.toml
cargo test --manifest-path plugins/browser/Cargo.toml
```

`http_contract` uses actual loopback sockets and an HTTP proxy, including isolated
child-process proxy environment overrides. `helper_uds` submits the typed JSON to
the real helper HTTP endpoint, claims it with a separate consumer credential,
starts the actual plugin executable through `weft-plugin-host`, consumes bytes
and the clean terminator, restarts it and rejects the stale route attempt. Another
UDS contract cancels a stalled HTTP body and checks closure before host shutdown.
There are no account credentials and no mock completion path.

The selected resource-scope and helper-interaction repairs have focused
regression entries:

```sh
cargo test --manifest-path plugins/browser/Cargo.toml --test http_contract final_resource_scope_
cargo test --manifest-path plugins/browser/Cargo.toml --test helper_uds helper_http_claim_becomes_a_real_uds_download_and_restart_has_a_new_instance
```

The two `final_resource_scope_` contracts use real HTTP to cover same-tag,
same-length resources with different bytes, rejection before any incorrect frame,
changed resolve versions, and rejection when the read probe changes resource.
The first also proves a normal redirected read before inducing drift. The UDS
contract retains its byte, completion and restart assertions with every request
redirecting to the same final resource. Existing timeouts are unchanged. These
corrections and the [popup interaction contract](../../browser-helper/extension/README.md)
retain their original evidence; the native corrections were revalidated with
the current fixed pin as described above.

Still required centrally: compilation and the prepared tests, authorized real
extension execution, TLS profile/proxy behavior under the selected engine, real
NAS routing and real account/site coverage. No result above substitutes for those
runs.
