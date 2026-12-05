# Browser handoff v1

This is the shared Browser provider interface for site adapters and Management. The Rust crate has no
product storage, SDK transport or browser runtime. Its default features have no route dependency. Secret-bearing
values intentionally have no `Debug`; `Serialize` is for authenticated transport,
never durable settings, logs or stable Target metadata.

`Capture` has `version: 1`, `capture_id`, `provider`, `captured_at_ms`,
`expires_at_ms`, `page: CapturedPage`, `media: Vec<CapturedMedia>`, and optional
`page_metadata: Option<CapturedPageMetadata>`, `selected_asset_ids: Vec<String>`,
and `observed_snapshot: Option<ObservedSnapshot>`.
`CapturedPage` contains `url`, `title`, optional `source_key`, and optional
`headers: ScopedHeaders` for that exact page origin. Page-session headers let a
site adapter resolve authenticated page facts; they are never copied to media.
`CapturedPageMetadata` carries optional `title`, `author`, `summary`,
`published_at`, `tags`, and `canonical_url` for generic and site captures.
`selected_asset_ids` restricts a capture to a selected subset of items/pages
while retaining work-level metadata. `ObservedSnapshot` is a bounded,
site-agnostic structured work/asset projection for passively observed site
adapters and is rejected for generic `provider: "browser"` captures.
`CapturedMedia` contains `url`, `display_name`, optional `source_key`, and
`headers: { origin, values: [{ name, value }] }`. `origin` is the exact
scheme/host/port origin of that media request without a trailing slash.
Only HTTP(S) locators are accepted; userinfo, blob URLs and command payloads are not.

The extension submits `provider: "browser"` and null source keys. Rust derives
`page_id` and `media_id` with domain-separated, length-delimited BLAKE3 over the
provider, normalized page identity and media identity. URL fragments are removed;
meaningful query parameters are preserved. Reordering candidates or changing a
display name does not change identity. Generic signed-URL renewal is **not**
inferred to be the same file. Site adapters must validate canonical site keys
in Rust, set their own provider namespace, and supply stable page/media keys
before delegating. A browser-supplied key is never proof of a site's identity.

`Capture::parse/encode/validate(now_ms)` enforce a 512 KiB envelope, 1–128 generic media
(site namespaces can hand off a page alone for site-specific resolution),
32 headers / 32 KiB per media, 16 KiB URL, unique media identities, and a maximum
five-minute lifetime (30 seconds clock lead). Transport/framing/conditional/
proxy headers are reserved. All captured headers are origin-sensitive.

`CaptureReceipt` contains only version, capture ID, page ID, media IDs, expiry,
and `state: accepted | claimed | revoked`. It means admission to an expiring
in-memory inbox, never a job ID, durable receipt or successful download. A retry
of the same capture ID and exact decoded payload returns the existing receipt;
different content under that ID conflicts. Claim/revoke leave a bounded tombstone
until expiry. Restart discards the inbox and all credentials. Lost claim responses
require reconciling the host operation; never blindly repeat a business command.

Management consumes `Receiver::claim` or the consumer-authenticated claim endpoint and
forwards Capture through its authenticated product transport. It acquires a route engine
lease on the machine/network namespace executing the provider, then supplies
`trove_plugin_browser::BrowserContext { version: 1, capture, route: RouteLease }`
as SDK context bytes. The extension never chooses routes or receives RouteLease.
Streaming discovery lists a `page_id`. Describe-only discovery and reads address a `media_id`.

`BrowserPlugin::for_provider(namespace, artifact)` allows a site adapter to reuse
the file path after validating its own keys and source facts. `BrowserHttp` is a
real wreq Chrome136 TLS/HTTP2 transport; it does not implement page parsers,
playlists, browser execution, DRM, segmented downloads or provider remote jobs.

The route engine requires `route.validate()` and equality of plugin ID, request ID and attempt
with SDK Call. The plugin SDK's numeric invocation lease is unrelated to the route engine's string lease.
The host holds Acquire until every provider operation/body has closed, cancels
the invocation on Acquire revoked/EOF/error, then explicitly Releases and waits
for ACK (Engine reap). The plugin fixes the same full route for every hop, disables
environment proxy/retry/redirect defaults, and never retries via direct. Its SDK
call cancellation drops the lazy body; no provider producer task is detached.

## Ingest context encoder

The optional `route-context` feature exposes
`encode_ingest_context(&Capture, &weft_route_client::RouteLease, now_ms)`.
It uses the exact route-client revision fixed in [Cargo.toml](Cargo.toml),
validates the Capture envelope/lifetime and complete lease, checks the provider
namespace, and serializes only `{version: 1, capture, route}`. It never acquires
a permit or constructs an invocation. The owner supplies the lease from its
actual claim and retains its permit until the entire ingest execution joins.
Management additionally rejects inputs and complete contexts above 64 KiB.
The standalone receiver and browser provider retain their existing default
features, protocol budgets, provider pins and read/version behavior.

## Explicit browser credential refresh

`CredentialTarget` is the host's exact Account/node/session and revision snapshot,
bound to a `RuleRef` and validated `CollectionRule`. `CredentialRefresh` carries
that reference, typed `Text | CaptureV1` materials, exact origin, request/session
IDs and fresh timestamps. The complete declaration stays in the host; only its
collection plan reaches the extension. Provider packages ship
`browser-credentials.v1.json`; there is no second fixed-provider dispatch table.
See the [serde grammar and host API](DECLARATIVE-CREDENTIALS.md).

Cookie providers either allowlist exact cookie names or retain auxiliary Cookie
state while requiring named login fields. `cookie_value` fields bind to their
referenced cookie pair; positive decimal IDs remain canonical decimal strings.
These checks do not prove account identity. `session_capture_v1` retains the
empty-media Capture, exact page origin, Bearer/UA, declared query fields and
five-minute lifetime, with its capture ID/timestamps bound to the refresh
envelope. Origin validation does not admit another provider, HTTP, arbitrary
ports or embedded credentials. Cookie/UA/envelope bounds are 16 KiB, 1,024 bytes
and 32 KiB; dynamic headers have individual 16 KiB limits or narrower per-field
bounds declared by the provider.
Secret-bearing types omit Debug. Rules, plans and complete native control frames
are limited to 32 KiB; context input/output is limited to 64 KiB. Declaration
validation rejects executable rules, unknown capabilities and route mappings.
Generic cookie/header providers need only validated data; `token_identity_v1` and
`session_capture_v1` remain explicitly bounded built-in collection capabilities.

`validate_for` checks material fields, rule and session identity against the
prepared target. `ValidatedDeclaration::apply_context` revalidates freshness and
maps only declared context paths under the caller's existing credential CAS.
Untouched settings survive, including explicit routes, DRM/signing configuration
and the original stored origin text. Registration owners must compare the live
full RuleRef and hold that binding through CAS; this crate does not own
registration.

The DTO is shared by explicit native collection and the existing loopback inbox.
It introduces no credential store or upstream verification. Only a Management CAS
acknowledgment can report Updated; that state does not authenticate Account.remote_id.
