# Library media composition

This module owns one bounded Trove directory page, a product Client, at most five
media selections (one viewer and four visible thumbnails), and one concrete native
or Web backing. Native owns a media cache; Web owns a byte-only Range callback.
Both use the same directory, watch, admission and shutdown worker and the existing
TroveMediaSession. Native also uses Host, ManagedFiles, the fixed-version read cache and CacheSource. There
is no second index, downloader, player or job publisher.

## Native entry points

`TroveLibrary::open_existing(root, workspace_id, location)` strictly opens a
provisioned `TroveHost`. Initialization remains the explicit `TroveHost::initialize`
operation. `LibraryLocation::Local` uses that Host's Owner and ManagedFiles.
`LibraryLocation::Pair { pairing_id }` resolves the saved pairing through that
Owner; the same authenticated remote Client serves metadata and the fixed-version read cache. Missing
pairings fail. The fixed-version read cache requires the existing HTTP(S) transport.

Embedded Rust hosts use `from_host(host, workspace_id, location)`. This opens no
second Owner or CAS and leaves the supplied Host open after product close. The
outer owner must close the product before closing the Host. A second live Library
for the same location cannot reopen its exclusive media cache.

Each cache uses the default read cache limits. Local reads own `media-cache` under
the Host root. Each peer owns `media-cache.peer-<digest>` there, scoped by the
workspace and pairing ID. Both can be active and close independently.
CAS, ingest staging, mount caches and `media-derive-scratch`
remain separate. Media sources borrow this cache; an individual source never
closes the cache, product Client or Host.

## Portable original media

Rust uses `TroveLibrary::from_client(&client, workspace_id, range_io)`. It rejects
a closed Client before borrowing its connection, then calls `independent()` once
to own a product cancellation domain. Closing the Library leaves the caller's
Client usable. Every media source borrows that same product domain; no per-source
Client or transport is created. The supported connection is direct HTTP(S), using
Fetch on WASM and HTTP for native contracts. Direct, Port, Unix and routing headers
`x-weft-pair`/`x-weft-remote` are unsupported because their file origin is not
provided by the existing API.

WASM exports `open_peer(workspace_id, url, token, range_io)` for hosts without a
Rust Client bootstrap. It delegates once to the existing `Client::peer(&url, "",
&token)` factory, which retains Connect authentication and browser TLS trust.
Hosts already owning a Client use `from_client`; they must not reconstruct a
second connection from its credentials. The constructor runs as owned work:
initial refresh and failure cleanup complete even if its observer detaches.

`LibraryRangeIo` performs only HTTP byte I/O. Rust supplies a capability URL from
the authenticated connection's origin, an exact Range, strong If-Match and an
exact `max_bytes` in 1..=256 KiB. The callback receives the existing
`MediaReadCancellation`; it must signal real transport cancellation and await
fetch/body/cancel completion before returning. It sends no Connect Bearer or
routing headers and does not select an Item, renew a ticket, construct a source
descriptor, or report Ready. Requests contain capabilities and must not be logged.

`LibraryRangeResponse` retains status, ETag, Content-Range, Content-Length, visible
Content-Encoding and bytes. Before headers, callback failure is `Err`; after
headers, `body_error` and independent `cleanup_error` preserve both the response
and cleanup facts. `LibraryRangeIoError` has only `Aborted`, `Io` and `ByteLimit`.
The callback's `close()` retains its first independent cleanup error. A normal
abort must not be misreported as a second cleanup failure.

Opening rechecks the selected Item hash/size and obtains a real 60-second OpenRead
ticket whose size must match. The source remains Original/CAS/Pinned. Rust checks
206, exact strong ETag and Content-Range, decimal Content-Length, visible
identity/no encoding, exact bounded bytes and separate body/cleanup outcomes.
412 is SourceChanged; protocol or byte-limit mismatch is Integrity. Already
established HTTP/header errors precede later body cancellation; a genuinely
aborted body precedes its short byte count. Control failures map to existing
typed errors and never expose raw URLs or service messages.

401/403 permits at most one same-hash OpenRead and retry after the old response
actually drains, provided neither cancellation nor body/cleanup failure occurred.
A ticket mutex coalesces concurrent expiry. Renewal never re-reads the mutable
Item or uses the client clock to extend server expiry. Started control futures
and callback futures are awaited to completion, including during shutdown.
There is no reconnect, fallback, whole-file Blob, local CAS or new Web cache.
The server FileReader verifies CAS blocks; this adapter verifies the authenticated
fixed identity and HTTP byte contract, without client-side manifest/BLAKE3 checks.
A missing browser-visible encoding header is not proof of raw wire encoding.

## Directory and selection contract

`snapshot()` and coalescing `states()` expose `LibraryView`. Rust retains only the
current page of at most 64 entries. `show_directory(parent_item_id)`, `next_page()`
and `refresh()` replace that page. The cursor is an opaque live keyset cursor.
Watch changes clear the cursor and validate the live window at its first
displayed entry. A missing anchor is an explicit error. Late reads cannot
replace newer pages. There is no recursive traversal
or accumulated directory history. The command queue admits at most 16 requests.

Each `LibraryEntry` keeps canonical Item ID, optional Entry ID, display name,
kind and optional `LibraryFile { hash, size, media_type }`. Aliases remain separate
directory entries. `open_entry(entry)` verifies the complete row against the
current page and opens that exact alias. `open_item(item_id, expected_hash,
expected_size)` requires a single matching row and rejects ambiguity with
`InvalidInput`. Foreign hosts do not pick a filesystem path or
construct a CAS identity. A stale selection returns `VersionChanged`, and a
metadata version conflict also refreshes the page. A later page revision can
supersede pending work with `Cancelled`; hosts render the new Rust view.

Opening checks the real `Client::item_get_file_meta` against the selected hash and
size. Local opening additionally checks the Item's Ready fact and verified byte
count, opens that exact hash through the same ManagedFiles, and checks its
manifest. It never implicitly downloads an unready local file. Pair opening pins
the exact remote manifest and lets the read cache perform bounded reads and ticket renewal.
Subsequent reads never re-resolve the Item, even after `SetFile`.

`TroveLibraryMedia::media()` returns the existing `TroveMediaSession`; `info()`
provides display metadata and its explicit representation. Existing image,
comic and video consumers keep their existing budgets and backend protocol.
Original sources have CAS identity and Pinned channel. This module does not
change any production media budget.

## Real media derivation results (Rust only)

`derive_image(original, demand, tools, executable)` accepts the existing image pipeline Rust
request. Actual tool identities come from media derivation `inspect_tools`; request conversion
calls the `weft_media_derive::image_request` entry point. The selected
Item's immutable content version is its hash. The existing media derivation `start/wait`
uses this Host's ingest runtime, CAS, and a separate scratch directory. The
product worker keeps the run until it completes or `cancel_and_wait` drains it.
Dropping the derive observer or closing the product requests cancellation.
Normal cancellation stays `Cancelled`; a combined cleanup failure is also kept
in the product's final close report.

`open_ready(original, ready)` accepts an actual `ReadyDerivation` from that media derivation
path. It checks publication identity, original hash/size, completed state and
output Item metadata. It preserves the entire result; the Rust-only
`TroveLibraryMedia::derivation()` returns that retained record. No foreign
constructor accepts a Ready flag or arbitrary derived hash. Completed reuse may
have `report=None`. Management job lists are not consulted or duplicated.

The original is closed and drained before opening the derived reader from the
same cache. Source identity is the output CAS hash; representation retains the
original CAS hash. Thumbnail/Tile map to Preview, Remux to Remux, and H264Proxy to
Proxy. MIME comes from media derivation's operation because weft-ingest currently labels output files
as `application/octet-stream`. The original Item is never overwritten.

The first image pipeline recipe is a whole-image 1024-edge Thumbnail, including a
`TileReaderRequired` reason. It is a Preview, not an original-resolution tile
viewer. Local derivation requires a real worker executable and inspected tools.
The native foreign constructor does not discover or install them. The portable
Web backing rejects native Ready and derive commands. Remote preview and
remux use their own typed requests and publication checks on the existing
authenticated connection.

## Owned close and host ordering

`begin_close()` rejects admission, cancels derivation, and requests media Close.
The platform must release image/comic input, pixels, buffers and leases while
keeping its video backend pump alive through a real Closed acknowledgement.
Awaiting product `close()` before releasing those resources will remain pending,
as required by the existing media contract. When switching one selection, close
only that media wrapper; sibling selections and the Library remain usable.

Rust's retained worker drains accepted work and late undelivered media, waits
for every media close, then closes the media cache, product Client, and finally
an owned Host. Web instead closes its shared Range callback once after every media
join, then closes the product Client. Source close only releases its own ticket
and preserves its cleanup error; it never closes shared I/O or a sibling Client.
Repeated close observes the same retained `LibraryCloseReport`.
Dropping an observer does not cancel shutdown. Media entries are pruned only
after close completes, and failures survive pruning. Registry references to
the product are weak.

Close reports use fixed error classes and completion facts, without raw database
paths, URLs, ticket errors or content. `client_local_drained` checks the actual
Client calls/watches/buffered gauges and closed flag. The separate
`client_cleanup_acknowledged` is the API's acknowledgement: an HTTP Client can
return false after successfully draining local work. `host_closed=None` means
the Host was borrowed or absent, not that a remote Host was closed. Web has no
cache and leaves `cache_closed=false`; successful Web close uses the media/client
drain facts and absence of errors, together with actual callback drain evidence.
For ordinary media slots, `media_drained` is false if any retained media report
contains errors (including omitted detail), or if waiting for it fails. The
image selection's existing `media_drained` remains a completion fact independent
of its error group; every caller must also inspect first/cleanup errors. Panic/forced process termination
cannot promise successful cleanup.

`interrupted_cover_reads_only` is a separate fact for an explicitly confirmed
reconnect to the same local daemon. Both the watch and each failed Cover read
must independently establish a local daemon interruption. The Unix transport
may fail, or a live grant may end during cooperative daemon shutdown. The Host
immediately removes grant and ticket access before stopping its listeners.
During drain only, a matching grant and workspace can receive the payload-free
Connect detail `trove.host.v1.LocalFileGrantShutdown` with `Unavailable`.
Prior revocation, unknown grants and workspace mismatches remain denied.

Each failed session must have failed live read authorization, closed its reader
successfully without revocation, and retained no further or omitted media errors.
Multiple such sessions retain their errors in order. A permission denial observed
by the same Library during preflight, directory validation or a live read rules
out this fact even if no new reader was registered. Existing error projections
and cleanup reporting remain unchanged.
Unattributed I/O, foreground or adjacent failures, independent cleanup failures
and uncertain drains do not qualify. Cache and local Client drain must complete.
This fact never clears an error, changes `media_drained`, or initiates a retry.

## State and observation

The bounded worker drives a `rust_state::Store` for directory reads, alias
selection, watch validation and closing. Thumbnail rows and each fixed image
selection have their own task IDs. A changed viewport retires its old detail
request while preserving a whole-image preview. The worker retains physical
slots until media and control cleanup finish. Hosts measure visible rows and
use `LibraryThumbnailsView.max_rows` for the current limit.

An opaque video probe retains its original source, producer and page revision.
Apple and Web send unordered checkbox indices to `remux_draft` and display
the returned eligible tracks. Only the draft orders the indices. The submitted
`remote_remux` command requires strictly increasing indices, a current source
and the same library. Reaching the limit leaves checked tracks removable.

A native capture transfer exposes `can_query`, `can_cancel` and `control_active`.
The remote worker uses the same admission rule, including submitted child jobs.
`capture_ready` reads the current settled receipt from the library's own capture
session. It returns the verified file to locate its folder. A matching directory
entry is available only after validation of the current page, alias and version.

Native progress streams run under a library-owned actor. Dropping one observer
releases only its stream. Library shutdown joins even an idle subscription
before closing its borrowed transports. Management remains responsible for
durable job execution, progress and terminal results.

Rust hosts can opt into `set_metrics_enabled(true)` and use `drain_metrics()`
for a destructive read. The 64-event buffer contains fixed categories only.
Disabling it discards pending events and loss counts. Full recordings contain
private inputs. Only synthetic tests record them, and replay uses the pure
reducers without a client, driver, exporter or file store.

## Contracts

`tests/library_media_contract.rs` prepares real temporary Host/SQLite/CAS
contracts for paging/watch, fixed versions, Ready admission, sibling isolation,
media capacity, detached close, typed backend failure, strict reopen and Drop.
The backend acknowledgement test models the typed protocol; it is not playback
evidence. The explicit central media derivation test requires `WEFT_M12_IMAGE` (an actual large
or tiled media fixture image), `WEFT_M10_VIPS`, `WEFT_M10_VIPSHEADER` and
`WEFT_M12_DERIVE_EXECUTABLE`. It fails when these are missing; it does not install
tools or substitute fake outputs. Run that opt-in test with `--ignored --exact`.
It checks actual image pipeline demand, media derivation Ready/weft-ingest publication, Preview bytes and header,
unchanged original, reuse with no report, lineage and owned close. It does not
decode pixels or report a visible platform frame.

`tests/library_web_contract.rs` and its exclusive support prepare real SQLite,
authenticated Client/FileService and TCP FileHttp contracts for bounded pages,
fixed selection, a >8 MiB source, same-hash ticket renewal/coalescing, strict
protocol errors, shared-I/O isolation and detached observers. Its finite native
byte adapter owns and joins each TCP driver; explicit gates retain pending work
after cancellation until actual cleanup returns. Native media contracts and
budgets are unchanged. The separate ignored
`actual_server_time_expiry_403_renews_same_hash_after_item_changes` contract waits
61 seconds for the real 60-second ticket, without a fake clock or TTL override;
run it explicitly with `--ignored --exact`. Ordinary contracts additionally
invalidate a real server ticket registry and observe 403. Neither fixture proves
browser fetch cancellation, trusted TLS/CORS, visible rendering or the required
browser pause over 300 seconds. Those remain central product runs.

## Media close reports and scalar projections

The private media close path returns the retained Weft `MediaCloseResult`, while
`TroveLibraryMedia`, image output and thumbnail public close methods keep their
existing `Result<(), LibraryError>` signatures. Those methods project the first
classification only. The underlying `media().close()` and
`media().snapshot().close_result` expose the full media report; a scalar Library
result cannot replace it.

Ordinary MediaSlots, image selections and thumbnail lifetimes consume each
media first error followed by every known cleanup error in order. They preserve
equal classifications from distinct errors. A nonzero omitted count appends one
`LibraryError::Media` marker for incomplete detail, not one invented error per
omission. The exact count, including saturation, remains in the media report.
Existing selection IDs and reported/original-reported markers ensure that prune,
explicit cleanup and final Library close do not import the same report again.
An observer failure does not mark an undelivered terminal media report reported.

The parent Library retains the complete mapped groups. The thumbnail window's
existing separate summary still has a 32-cleanup cap and no omitted field; it is
not a lossless media report. Neither this summary nor scalar projections add
image/thumbnail functionality or alter their public DTOs.

The Web backing no longer reimports its shared source-cleanup slot after Runtime
has merged each media report. That slot only retains the existing scalar I/O
callback replay check; a distinct I/O close classification still enters Library
cleanup. The unchanged `LibraryRangeIo.close` scalar cannot distinguish an
independent error with the same classification from its retained replay; the close-report change
does not claim new lossless detail at that leaf boundary.
