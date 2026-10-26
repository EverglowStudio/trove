# External HTTP directory plugin

A small external provider that can be copied out of Trove and built as its own
Cargo workspace. It discovers an HTTP resource directory, resolves stable
entries and streams version-pinned bytes through the public Weft Unix Connect
transport. All content comes from actual HTTP requests; the provider contains
no synthetic success frames or embedded media fixture.

The executable depends on `weft-plugin-sdk`, `weft-route-client` and general
HTTP/serialization libraries. Its host example and process tests use
`weft-plugin-host`. All three Weft crates are pinned to the complete published revision
`f29909f00e1594471e3e1bb0d594e14b6572f67d` of
`https://github.com/EverglowStudio/weft.git`. There are no relative dependency
paths, Trove crates, core/storage/Loro dependencies, product DTOs, database
snapshots or CAS paths. The crate owns its `[workspace]` and lockfile.

## Files and identities

```text
external-example/
  Cargo.toml                 independent Cargo workspace
  Cargo.lock                 generated and committed by the integration owner
  rust-toolchain.toml         Rust 1.98.0, independent of Trove's parent
  src/
    main.rs                  caller-owned Unix listener and SDK Server
    lib.rs                   manifest, discover and resolve
    model.rs                 resource and cursor validation
    http.rs                  per-call context, route and bounded HTTP bodies
    read.rs                  conditional Range reads and terminal framing
  examples/
    context.json             anonymous loopback directory configuration
    host.rs                  executable registration and stream consumption
  tests/
    http_uds_contract.rs     public host and actual independent processes
    support/mod.rs           temporary TCP HTTP origin/proxy, synthetic bytes
  scripts/check-standalone.sh
```

The plugin ID is `example.http-directory`; the protocol is SDK version 1 and
the capabilities are `discover`, `resolve` and `read`. Set
`WEFT_EXTERNAL_EXAMPLE_ARTIFACT` **at compile time** to a nonempty immutable
build identity of at most 256 bytes (for example, a complete source commit
plus a fixed build profile). `env!` embeds it in the executable and host
example; Cargo tracks changes to this value. The host must register that exact
artifact value. A runtime environment variable cannot replace the embedded
identity. The SDK assigns the random instance ID; it changes after restart.
Manifest identity checking is registration validation, not cryptographic
executable attestation.

## Per-call context and explicit routing

Each discover, resolve and read supplies its own UTF-8 JSON `context`:

```json
{
  "version": 1,
  "base_url": "https://directory.example/",
  "route": {
    "plugin_id": "example.http-directory",
    "request_id": "request-id",
    "attempt": 1,
    "lease_id": "route-lease-id",
    "node_id": "direct",
    "node_revision": "direct-v1",
    "engine_generation": 1,
    "endpoint": {
      "kind": "direct"
    }
  },
  "bearer_token": "synthetic-example-token"
}
```

`bearer_token` is optional; omission means anonymous access.

`route` is the serialized `weft-route-client::RouteLease` acquired by the host
for this invocation. The plugin validates the lease and matches `plugin_id`,
`request_id` and `attempt` to the SDK call before using it. A direct endpoint
requires `node_id="direct"` and `node_revision="direct-v1"`; a mixed endpoint
requires a nonzero literal loopback socket address. The host supplies all lease
identity and generation fields and owns cancellation, revocation and Release ACK.

Mixed endpoints use the host bridge's HTTP proxy interface. HTTP origin URLs are
limited to loopback fixtures; other origins require HTTPS. Origins must have a
root path, no query, fragment or user information. The client ignores
environment proxy configuration and `NO_PROXY`, disables all redirects and
automatic retries, and never switches routes or credentials after an error.
Directory and content requests use the same explicitly selected route and
origin. A bearer token never follows a redirect to another server.

Context is at most 16 KiB; each endpoint URL is at most 2,048 bytes and a bearer
token is at most 4,096 bytes. Unknown context fields and versions fail. Context,
credentials and clients live only for the active call/stream. No config file
is read by the provider and nothing is persisted. Keep the same source context
with its resolved targets: IDs and ETags belong to that directory origin.
The example emits no provider logs. HTTP failures expose fixed messages rather
than request URLs, response bodies, credentials or Reqwest error text.

## HTTP directory contract

This is a documented example service contract, not an adapter to arbitrary
HTML directory listings. An independent service implements these three GETs:

| Operation | Request | Successful response |
| --- | --- | --- |
| Discover | `/directories/{id}/entries?limit=128&cursor=opaque-token` | HTTP 200, bounded JSON page |
| Resolve | `/entries/{id}` | HTTP 200, one JSON entry with the requested ID |
| Read | `/entries/{id}/content`, `Range`, `If-Match` | HTTP 206, exact bytes, ETag and Content-Range |

The initial directory ID used by the host example is `root`. IDs contain
1–128 ASCII letters, digits, underscores or hyphens. They identify resources;
display names and locations do not define their identity. An entry is:

```json
{
  "id": "media",
  "name": "Example clip",
  "version": "\"revision-1\"",
  "size": 1048576,
  "directory": false
}
```

`version` is the exact quoted, strong HTTP ETag (2–256 printable ASCII bytes
including quotes; weak `W/` tags are rejected). The service must change it
whenever that resource's representation changes. Names have at most 512 bytes
and contain no control characters. Directories use `directory: true` and
`size: null`; files require a nonnegative `u64` size. Target metadata is empty:
it carries no signed content URL, bearer token or copied context. Upstream
fields outside this schema are rejected.

A discovery response wraps entries with an opaque continuation token:

```json
{
  "entries": [
    { "id": "media", "name": "Example clip", "version": "\"revision-1\"", "size": 1048576, "directory": false }
  ],
  "next_cursor": "page:next"
}
```

Use `next_cursor: null` for exhaustion. The service returns at most the
requested 1–128 entries, with unique IDs per page. A continuation token is
nonempty, at most 1,024 bytes, contains no control characters, advances from
the previous token and accompanies a nonempty page. The provider wraps it in
an at-most-8-KiB SDK cursor tied to the normalized origin, directory and page
size. The caller passes SDK cursors unchanged. This is live pagination; it
does not promise a snapshot across a concurrent directory edit.

Every metadata HTTP body is capped at 256 KiB before JSON decoding. The SDK
also enforces its independent 1 MiB encoded control-message bound. This
example does not collect a complete directory in memory.

## Fixed versions, byte ranges and lifecycle

A read requires the resolved file ID, strong ETag and size. Each upstream
Range GET requests **at most 256 KiB** and sends `Accept-Encoding: identity`
and `If-Match: <pinned ETag>`. Every response must be 206, echo the exact ETag
and match `Content-Range: bytes start-end/size`; when supplied, Content-Length
must match the block. Encoded responses, ignored ranges, missing ETags,
changed versions, short bodies and excessive bodies fail. HTTP 412 maps to
`aborted`, requiring an explicit resolve/retry. Bytes from a newer version
are never appended to an older read. A later failing block can follow
previously consumed blocks, but no completion frame follows that failure.

The provider assembles and verifies one bounded HTTP block before yielding it
as a data frame. This deliberately simple example pays for a GET per block;
it is not a throughput claim. It retains one application block and the
current Reqwest input chunk, without a producer queue or background downloader.
Runtime/HTTP/TLS/OS buffering is separate from these application bounds.
Per-call clients have no idle connection pool. Connect establishment has a
10-second timeout and HTTP reads a 30-second timeout; the host supplies the
whole-call deadline, including scheduling and backpressure.

Offsets are absolute `u64`; optional lengths select an exact range. Invalid
or overflowing ranges fail without HTTP. EOF/zero-length reads and empty
files re-resolve metadata, verify the same ID/ETag/size and return one
completion frame without requesting a byte range. There is no whole-file
quota or whole-file buffering; the prepared fixture includes a synthetic
offset above 4 GiB, not an actual multi-GiB transfer benchmark.

The SDK implements Open, random instance identity, leases, sequence/offset
validation, the eight-frame cumulative ACK window and cancellation. The
provider only echoes `Call.invocation` verbatim, emits sequence 1, 2, ...,
then one `complete` frame and clean EOS. It has no second supervisor or ACK
implementation. An unacknowledged eighth frame prevents the ninth Range GET.
Dropping/canceling the stream drops its active HTTP response/future. The host
owns admission (8 global slots, 2 per plugin, 128 queued calls), Shutdown,
process reaping and the private socket directory. New registration requires
closing/removing the prior instance. No restart or replay is automatic.

Call `ReadStream::cancel_and_wait` when cleanup must finish before proceeding,
and always await `Host::close`. A complete frame alone is insufficient:
consume through `Ok(None)` to validate clean transport EOS. This is transport
success, never an ingest, SQL or CAS receipt. The provider makes no product
state changes and launches no child process. Process isolation is not an OS
sandbox; SIGKILL and runtime destruction cannot guarantee graceful cleanup.

## Central build, contracts and independent-copy proof

The central macOS run passed all eight real HTTP/UDS contracts, strict Clippy,
and the independent-copy run of the same eight contracts on 2026-09-20. The
plugin owns its committed `Cargo.lock`; Trove's root manifest and lockfile are
not inputs. Live-site accounts, private media and NAS egress were not tested.
Run the following commands in the exclusive central build slot to reproduce
the bounded fixture validation.

From this directory, using an existing assigned cache (never concurrently
with another worktree compiling this package):

```sh
: "${EXTERNAL_EXAMPLE_TARGET_DIR:?set the centrally assigned existing absolute target directory}"
export CARGO_TARGET_DIR="$EXTERNAL_EXAMPLE_TARGET_DIR"
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_NET_GIT_FETCH_WITH_CLI=true
export WEFT_EXTERNAL_EXAMPLE_ARTIFACT=v17-http-uds-fixture
cargo generate-lockfile --manifest-path Cargo.toml
cargo fmt --manifest-path Cargo.toml --all --check
cargo test --locked --manifest-path Cargo.toml --all-targets -- --test-threads=1
cargo clippy --locked --manifest-path Cargo.toml --all-targets -- -D warnings
sh scripts/check-standalone.sh
```

The last command copies only the standalone project and its generated lockfile
to a temporary directory, runs the actual HTTP/UDS contracts there with the
same assigned cache, then removes that copy. It does not copy a target,
dependency checkout, parent Cargo configuration or Trove sources. Each owned
plugin also runs with an unrelated empty working directory. No Cargo
invocation is hidden inside the Rust tests; the owner controls build order.

`tests/http_uds_contract.rs` exercises these real wire/process checks:

- 130 distinct entries across pages, query-scoped cursors, resolve identity,
  empty directories and validated bytes through more than one credit window.
- Absolute offsets above 4 GiB, empty/EOF reads, invocation echoes, exact
  sequence/offset/data bounds, completion and clean EOS.
- Weak or changed versions (including a change after the first block),
  ignored/malformed/truncated/short/excessive/encoded ranges, invalid input,
  duplicate/oversized pages and bounded metadata bodies.
- Explicit direct routing despite hostile proxy environment variables, a
  real forwarding loopback HTTP proxy, proxy shutdown without direct fallback,
  and refusal to forward a bearer credential through a redirect.
- An independently spawned executable with raw public SDK Open/ACK calls:
  eight real HTTP blocks, no ninth GET without ACK, one cumulative credit
  releasing exactly one block, and rejection of a retired lease.
- Stalled HTTP bodies released by explicit cancel, stream drop and host close;
  graceful process exit, explicit replacement with a new instance and rejection
  of calls through the closed handle.

The fixtures use only loopback TCP, synthetic bytes and temporary Unix sockets.
These checks do not establish live-site account behavior, HTTPS CONNECT or
SOCKS5h egress, NAS routing, multi-GiB throughput, OS sandboxing or durable
product ingestion. Those are separate integration concerns.

## Build and register your own executable

After fixing the source and the lockfile, select an immutable production build
identity and build both the plugin and this public host example:

```sh
export WEFT_EXTERNAL_EXAMPLE_ARTIFACT=your-complete-source-revision-and-build-id
cargo build --locked --release --manifest-path Cargo.toml --bin weft-external-example --example host
"$CARGO_TARGET_DIR/release/examples/host" \
  "$CARGO_TARGET_DIR/release/weft-external-example" \
  /absolute/path/to/context.private.json media
```

Provide an HTTP directory service matching the contract above. The checked-in
`examples/context.json` is an anonymous loopback configuration template, not a
running service. Keep credentials outside Git. The host example reads at most
16 KiB of context, validates the supplied typed lease and creates the matching
request/attempt, registers `Registration::executable(PLUGIN_ID, ARTIFACT,
executable)`, fetches the first root page, resolves the requested ID, consumes
the read through EOS and awaits host close even on failure. It prints only
counts and discards the bytes; replace the consumption point with your own
authorized application integration. In another Rust host, depend on the same
fixed `weft-plugin-host` revision and supply the plugin's embedded artifact
identity at registration.

The host supplies `WEFT_PLUGIN_SOCKET` and `WEFT_PLUGIN_PROTOCOL_VERSION`.
For manual SDK development, launch with those two explicit variables and
register `Endpoint::DevelopmentSocket(path)`; that endpoint remains owned by
its launcher, so host close does not stop it. The normal executable flow above
uses the host's owned-process lifecycle.

The published [SDK contract](https://github.com/EverglowStudio/weft/blob/d992327e95aba28a88370f9789765c4274625a96/crates/weft-plugin-sdk/README.md)
and [host lifecycle](https://github.com/EverglowStudio/weft/blob/d992327e95aba28a88370f9789765c4274625a96/crates/weft-plugin-host/README.md)
define the protocol; this example does not introduce a separate wire format
between the host and provider.
