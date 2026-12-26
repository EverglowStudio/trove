# Trove media bindings

`trove-ffi` is the shared UniFFI boundary for Apple and WASM hosts. It wraps the
actual `weft-media::MediaSession`, `ReadTask`, `ReadBuffer` and `ResourceLease`.
The Rust library owns desired/observed state, admission, generations, cancellation
and close. There is no decoder, invented playback event, JSON business protocol
or second host state machine in this crate.

## Library Capture

`TroveLibrary.enable_capture(CaptureConfig, management_token: Option<String>)`
uses the Library's existing native Host, workspace and Local/Pair Client. It does
not open another Host, database or pool. Local requires no management token;
Pair requires explicit NAS management authorization, converted immediately into
the Rust `RemoteConfig`. Web and unsupported backings return a typed
`CaptureErrorKind::Unsupported`. The config selects the parent, explicit route,
maximum file size, extension origin and IPv4 loopback port (19281 for the helper).

Local Capture requires a Host whose browser provider and route are already
configured, such as the existing Rust `from_host` path. `open_existing` reopens
Library storage; it does not restore executable registrations or configure
Capture providers. The Apple app therefore exposes Capture only for an existing
Pair with separate NAS management authorization. Its Local Library browsing and
media remain available, but there is no Local Capture enable control or provider
installation path. The NAS must already have its browser provider and route.

The returned `TroveCaptureSession` exposes `connection`, `snapshot`, `states`,
single-receipt `query`/`cancel`, `begin_close` and `close`. Only `connection`
contains the short-lived capture token; management authorization never appears
in this value or in snapshots, Debug output or logs. Do not log or persist the
connection. `states` emits the current snapshot and coalesces later updates.
Foreign object/stream drop detaches observation; the Library keeps the owner.
An admitted enable remains owned through registration or cleanup even when its
caller disappears. Only explicit `cancel` requests business cancellation;
remote close drains local observation without canceling the NAS job or closing
the borrowed Client. Local execution retains the existing Host contract.

Public Job identity/status, mapping, receipt and compacted-publication fields are
typed projections of the original Management/Host DTOs. Raw Job failure operation
and detail strings stay in Management; the category and validated error ID remain
available. `remote.ready` alone carries the Host's current NAS availability under
that mapping. HTTP acceptance, completed jobs, detached
observations and cancellation do not manufacture Ready. Provider `version` is
not proof of a historical version-to-content-hash binding. The original Library
page remains the authority for opening a file; a mapping is not a LibraryEntry.

Capture uses its own typed error with a first cause and separate cleanup causes,
including failures from progress observation. Current automatic-credential and
account-private errors retain their public classifications; both local and
remote deadline failures retain `DeadlineExceeded`.
RPC messages/details are not exposed; only fixed categories and validated error
IDs cross this boundary. `LibraryCloseReport.capture` independently records
Capture completion before Client/Host closure. Inspect its `local_drained`,
`first_error` and `cleanup_errors`; the original Library error fields do not
summarize this additional domain. Repeated close observes the retained result.

Capture integration requires centralized compilation, actual binding generation
and lifecycle execution. The dedicated `library_capture` contract includes real
Host lifecycle source and ignored production-browser and
provisioned-Pair cases; their presence is not runtime verification.

## Local Library job progress

`TroveLibrary::watch_job_progress(command_id)` returns a UniFFI stream of
`LibraryJobProgress` for a native Local Library. The command must belong to the
Library's workspace. Each update includes the phase, cumulative unique bytes,
repeated bytes, optional exact or estimated total, file counts and discovery
completion. A known percentage reaches 100 when the job finishes. Reopening
the Library can return a terminal snapshot with `restored` set, including after
the target details have been compacted. Closing the Library ends observation.

## Frozen interface

The media declarations live in `src/lib.rs`, `src/types.rs`, `src/reader.rs`,
`src/source.rs` and `src/resources.rs`. Names below are Rust names; generated Swift/JS use the
generator's ordinary camelCase method/field names. Swift package: `TroveFfiApple`;
Rust namespace: `trove_ffi`. Generate the real target's bindings instead of
handwriting declarations; the Unix-only `open_file` is absent from WASM.

- `TroveMediaSession::open_source(Arc<dyn MediaByteSource>) -> Result<Arc<Self>, MediaError>`
- Unix: `open_file(path: String).await -> Result<Arc<Self>, MediaError>`
- `snapshot() -> MediaState`; `states() -> stream<Result<MediaState, MediaError>>`
- `attach_backend() -> Result<stream<Result<BackendRequest, MediaError>>, MediaError>`
- `command(MediaCommand) -> Result<BackendRequest, MediaError>`
- `report_backend(BackendReport) -> Result<(), MediaError>`
- `read_at(generation: u64, offset: u64, length: u32, WorkPriority) -> Result<Arc<TroveMediaReadTask>, MediaError>`
- `reserve_resource(generation: u64, ResourceKind, bytes: u64, WorkPriority) -> Result<Arc<TroveMediaLease>, MediaError>`
- `select_reader(MediaFileHint, Option<SourceDescriptor>).await -> Result<MediaSelectionKind, MediaError>`
- `close().await -> Result<MediaCloseResult, MediaError>`
- `TroveMediaReadTask.cancel()`; one-shot `wait().await -> Result<Arc<TroveMediaBuffer>, MediaError>`
- `TroveMediaBuffer.generation() -> u64`, `length() -> u32`, `copy_into(destination: &mut [u8]) -> Result<(), MediaError>`
- `TroveMediaLease.generation() -> Result<u64, MediaError>`, `reserved_bytes() -> Result<u64, MediaError>`,
  `cancellation() -> Result<Arc<MediaReadCancellation>, MediaError>`, `ensure_current()`, `finish()`
- `MediaReadCancellation.is_cancelled() -> bool`, `cancelled().await -> ()`

DTOs mirror the shared media runtime, including source representation/channel, actual observed state,
capabilities, work priority, budgets and typed errors. `MediaState.close_result`
is absent while pending, otherwise it contains the same retained
`MediaCloseResult { first_error: Option<MediaError>, cleanup_errors: Vec<MediaError>,
omitted_cleanup_errors: u32 }` returned by `close()`. `BackendEvent::Closed
{ result: MediaCloseResult }` maps these three fields exactly in both domains;
there is no legacy `error` alias. A delivered `Ok(report)` is not a success claim:
only no first error, no cleanup errors and zero omitted errors means no errors.
The outer `Err` is a wait/observation failure that did not deliver the report.

The first error and up to 16 subsequent errors keep their capture order. Equal
error classes from different boundaries remain distinct. Further cleanup still
runs and increments the saturating omitted count; a nonzero count means incomplete
detail. The backend must supply only errors not already accepted by Rust. Rust
validates the complete report shape before acknowledging backend release; a
missing first error requires empty cleanup and zero omitted, and cleanup cannot
exceed 16. FFI conversion never truncates or repairs a malformed backend report.
Repeated session close observes the same report and does not reclose the source.
Times are unsigned microseconds. JS uses `bigint` for `u64`; lengths use `number`.

## Reader selection

`media_selection_hint` classifies name, MIME and platform observations for
thumbnail candidates. For an open source, both hosts call `select_reader`.
It probes image bytes before routing ordinary media and preserves the archive
format for comic readers. Explicit video requires the reopened Original to
match the complete descriptor captured before close. Only the backend can
report actual playback capabilities.

`TroveComicSession` returns previous and next index cursors, physical turn
directions and the visible window for measured strip geometry. Weft owns
navigation, page leases and generation changes. `TroveImageSession` returns
no input or frame for a derivative-only source. `next_frame` admits the
current Weft pass, and `TroveImageWork::failed` tells the renderer whether
to surface an error. The host owns pixels, decoder objects and actual drain.

## Source callback

`MediaByteSource` implements four methods:

```rust,ignore
fn descriptor(&self) -> SourceDescriptor;
fn read_at(&self, offset: u64, length: u32, cancellation: Arc<MediaReadCancellation>)
    -> BoxFuture<'_, Result<SourceRead, MediaError>>;
fn renew(&self, cancellation: Arc<MediaReadCancellation>)
    -> BoxFuture<'_, Result<SourceDescriptor, MediaError>>;
fn close(&self) -> BoxFuture<'_, Result<(), MediaError>>;
```

Each callback reads at most **256 KiB**, although a session read may request up to
**1 MiB**. Return `SourceRead::Data` with the exact bytes and pinned descriptor.
Weft checks their length and identity, version and size. For an expired renewable
channel return `SourceRead::Expired` after draining the response. Rust coalesces
expiry for concurrent ranges, validates the renewed descriptor through Weft and
retries each affected range at most once. A host must finish or
abort and drain its actual I/O before returning, including after cancellation.
Dropping a JS promise is not evidence that `File.arrayBuffer()` or fetch stopped.
An immutable File snapshot gets a unique controlled snapshot identity; a mutable
URL/name/path is not a content hash. Remote sources must validate their fixed
version and exact byte range on each read. A pinned source's `renew` returns the
typed `Unsupported` error. An unsuccessful `open_source` leaves cleanup to the
caller; after successful open the session owns the source exclusively.

WASM permits realm-local objects/futures. Native foreign implementations must
support calls from the Rust executor. The source is retained, may be called
concurrently, and must not be reused for another session. The callback contract
uses `reentrancy = allowed`: the fixed JS runtime's forbidden setting rejects a
second call to the same callback while any asynchronous call is pending. A source
can call its independent cancellation object; it must not synchronously wait for
session close from inside a read. `close` is idempotent,
preserves cleanup errors and releases source-owned handles after the last read.
There is no extra callback `dispose` method. The generated callback registration
is retained by Rust and released when the session's callback reference is dropped.
Call `releaseReference` on each cancellation object in `finally` after its
read/renewal and cancellation observer have finished; this releases a token handle,
not the underlying operation's reservation. Swift uses ordinary ARC.

Throw/reject a generated **declared `MediaError`** from callbacks, not a string,
arbitrary JS Error or DOMException. The fixed generator represents declared errors
as `UniffiError` with `errorName`, `variant`, `data` and message; use its generated
error class to construct a variant: `new MediaError("read failed", "Io", "Io")`.
The generated declarations are authoritative for constructor syntax.
Catch platform exceptions at the source boundary and map
to `Io`, `SourceChanged`, `Cancelled` or `Unsupported` as appropriate, after drain.

## Resource lifetime and close

`copy_into` synchronously fills an exact-sized writable view. Invalid lengths
return `InvalidInput` without touching the destination. The Rust lease validates
the generation before any write. Swift passes exclusive `inout Data`. Web passes
an unshared `Uint8Array` view, including its offset and length. WASM copies the
view across the boundary. Do not alias the view or mutate it during the call.
The default bindings use this API on Apple and browser WASM. For bridges that
cannot write back mutable arguments, including Electron and HarmonyOS, select
the `owned-byte-bindings` feature. It exports `copy_bytes() -> Result<Vec<u8>, MediaError>`
in place of `copy_into`. Both check the same ReadBuffer lease and generation.
The [Library example](../../apps/library-example/consume.mjs) holds the image input
and surface leases through decode, submission and disposal of the canvas.
The Rust ReadBuffer stays charged until its wrapper is
destroyed. Before copying, reserve
a separate compressed lease for the host allocation. Reserve enough for every
simultaneously live copy (for example chunks plus a constructed Blob); include
temporary FFI copy peaks in the host's bounded strategy. Release copied bytes,
object URLs, native surfaces and callback references before destroying the leases
that account for them. Keep the read-buffer handle through its copied-byte use.
JS uses the browser platform’s `releaseReference(object)` for opaque objects. Swift
releases the final strong reference. Garbage collection timing is not a budget
release guarantee. Budget figures describe admitted allocations, not process RSS.

`finish()` acknowledges actual completion and frees only an in-flight slot. It
keeps resident bytes charged even when it returns `Stale`/`Cancelled`. Call it when
work drains, and dispose the lease only after the allocation is no longer used.
Cancelling a read waiter may return `Cancelled` before the worker has drained;
the worker still retains its full reservation. `close().await` waits for that drain.
There is no cancellation-driven early refund. Each read waiter is consumable once;
another `wait` returns `InvalidInput`.

The shared `uniffi.toml` shields cleanup calls from caller cancellation. Rust
retains the result and owns repeated close. The binding keeps references alive
so the backend can acknowledge Close and observers can read terminal snapshots.
State streams are independent coalescing snapshots and do not retain the session.
Exactly one backend can attach. It must retain the session, execute full desired
requests and echo **both sequence and generation** with actual platform events.
To close, issue `MediaCommand::Close`, stop/drain the backend, dispose retained
buffers/leases, and report `BackendEvent::Closed` for the close request. Await
session close, inspect and retain its report, drain/close streams and dispose the
session. Only all required owner/stream acknowledgements establish full host
cleanup; the media report alone does not cover those additional owners. Do not await close
while retaining an allocation it must wait for. An unattached backend requires
no synthetic acknowledgment. No backend means no Ready/Playing report: an unattached native source remains
Opening until close; the Apple video backend owns playback.

## Generation and validation

Apple orchestration lives in `tools/apple.py`; shared actual Cargo/source resolver
is `tools/apple_sources.py`. `tools/web-bindings.py` consumes the same resolver for Web generation. Both invoke `tools/weft-bindgen` from the Weft checkout
actually selected by Cargo and verify the matching UniFFI gitlink/runtime/macros.
No fork checkout, generator copy or temporary probe is shipped in Trove.

Native, WASM, generated bindings and actual platform checks are run centrally by
the coordinating agent. Source preparation is not a passed compilation or runtime
claim. The root Cargo manifest pins the published Weft revision containing the shared media runtime; source receipts record its exact resolved runtime, macros and generator.

## Target-specific exports

Apple builds select `apple-bindings`, which includes `native-file-bindings`
and exposes the device browser, subscriptions, downloads, paired NAS imports
and Metal presenter to Swift. UniFFI discovers metadata on a native host
even for Web builds. Only the Apple binding feature enables these exports.
Unix Rust callers can use the same implementation directly.

Apple and Node generation enable the `native-file-bindings` Cargo feature to
export the Unix `open_file`, `open_existing`, and `connect_daemon` constructors,
`TroveUiApp::open_portable_management_unix` / `open_portable_management_paired`
/ `open_portable_management_paired_library`, and the local
and paired job progress streams. Rust callers on Unix can use those methods with
the default features. Browser generation uses the default
feature set and exports `open_source` with the retained callback contract along
with the portable `open_media_target` and `TroveUi*` session surface.
This keeps the native metadata and generated WASM host on the same available
API. The exported type/resource/source modules are public because the generated
Rust host invokes their canonical module paths. The root re-exports remain.

## Daemon client connect & fixed-version media targets

`TroveLibrary::connect_daemon(platform_sock, management_sock, workspace_id, file_grant_token, media_cache_root, location)`
(Unix, exported under `native-file-bindings`) connects to an already-running local
Trove daemon over UDS (`weft_core::client::Client::unix_with_headers` using
`trove_host::file_grant_headers`). It never opens a second `TroveHost` or SQLite
database and enforces that `media_cache_root` is strictly disjoint from the
daemon's own `media-cache` and data root.

- `LibraryLocation::Local`: reads immutable media through the app-private
  `FileCache::open_remote` over the local daemon's scoped UDS `FileService` +
  `FileHttp`.
- `LibraryLocation::Pair { pairing_id }`: resolves via
  `Client::via_pair("trove", workspace_id, pairing_id)`, requires an HTTP/HTTPS
  transport (returning `Unsupported` on Unix proxy transports), closes the base
  client, and reads remote media via `FileCache::open_remote`.
- `close()` drains all open media, closes the app-private cache, closes the UDS
  client (`client_local_drained`), and never closes the external daemon
  (`host_closed == None`).

`TroveLibrary::open_media_target(LibraryMediaOpenTarget)` (exported on both
native and WASM) opens any fixed-version file Item by `item_id`, `expected_hash`,
and `expected_size` without requiring it to reside on the legacy single-directory
current page. It re-verifies live metadata via `item_get_file_meta` (returning
`VersionChanged` on mismatch or `NotFound`/`PermissionDenied` on deletion or
cross-workspace access), checks local readiness on `Native(Local)` or uses
`open_remote` on `Daemon`/`Pair`/`Web`, and registers the returned
`TroveLibraryMedia` inside the Library runtime's bounded media slots and close
drain.

## Unified `trove-ui` session bindings

`src/ui.rs` exports `TroveUiApp` and the nine `trove-ui` session handles over
UniFFI on both Apple (`apple-bindings`) and WASM:

- Shared types: `UiFfiError`, `UiSnapshotEnvelope { revision, generation, json }`,
  `UiFactEvent { kind, json }`, and `UiCloseReport { clean, errors }`.
- Factory (`TroveUiApp::from_library(library, node_id, command_store_path)`):
  owns child session tracking and optional durable `JsonFileCommandStore` on
  native (or `InMemoryCommandStore` when `None` / WASM). Exposes
  `open_workspace`, `open_view`, `open_inspector`, `open_action_center`,
  `open_view_editor`, `open_media_stage`, `open_thumbnails`, `open_connection`,
  `open_coordinator`, `open_command_journal`, `open_portable_management`,
  `open_portable_management_with_transport`, `list_views_json`,
  `search_readiness_json`, `open_media_target`, `close`, and (Unix +
  `native-file-bindings`) `open_portable_management_unix` /
  `open_portable_management_paired` / `open_portable_management_paired_library`.
- Session handles (`TroveUiWorkspace`, `TroveUiView`, `TroveUiInspector`,
  `TroveUiActionCenter`, `TroveUiViewEditor`, `TroveUiMediaStage`,
  `TroveUiThumbnails`, `TroveUiConnection`, `TroveUiCoordinatorHandle`,
  `TroveUiPortableManagement`): each exposes
  snapshot/state access, intent dispatch, and idempotent `close()` (all
  registered in `uniffi.toml` `cleanup_methods`).
- Session-specific helpers and JSON conventions:
  - `TroveUiWorkspace::compute_layout_json(width, height, chrome_json)` defaults
    to `LayoutChrome::net()` when `chrome_json` is `None`; `persist_json()`
    serializes the current `WorkspaceSnapshot`.
  - `TroveUiThumbnails::complete_work_json(task_id, reply_json)` feeds host
    thumbnail decode replies; its snapshot JSON encodes `ready_leases` as a
    deterministic array of `OutputLease` objects (each carrying its `key:
    ThumbnailKey`) because JSON object keys must be strings.
  - `TroveUiPortableManagement` unifies management across Apple, Electron, and
    Web (R3 host-claim, foreign `UiManagementTransportCallback`, and native Unix
    UDS / paired HTTPS Connect RPC) without cancelling backend jobs on close.

## Library image preview

`TroveLibrary::preview_image(original: Arc<TroveLibraryMedia>).await` is a portable
UniFFI method returning an existing `TroveLibraryMedia`. It requests a whole-image,
frame-zero, recipe-one thumbnail with a maximum edge of 1024 pixels. It accepts
only a live Original belonging to the same Library and current directory revision.
The full expected `ItemFile` (hash, size and MIME) comes from that Original, and is
checked against the source Item before and after derivation. There is no foreign
Ready record, tool path, recipe parameter or alternate download API.

Local native Libraries call the same `TroveHost` and its explicitly enabled image
preview capability. Trusted Rust startup calls
`TroveHost::enable_image_preview(TrustedImageTools)`; `open_existing` does not enable
tools automatically. iOS returns `Unsupported` before inspecting or spawning tools,
including through the older Rust-only `derive_image` entry point. Pair and Web
Libraries use the portable typed preview client on their existing authenticated
connection. The NAS or paired host must actually enable and register that service;
an unsupported route is an error, with no fallback to local processing.

The old image pipeline `derive_image` and the Host preview service delegate actual media derivation
start/wait/cancel-and-wait to one Rust helper. The Local path retains a real
`ReadyDerivation`; a remote receipt never constructs one. Remote Ready is usable
only after operation identity, fixed recipe and normal stream EOF validation, then
fresh original and output Item metadata reads. Published MIME is compared before
the fixed thumbnail recipe presents the output as `image/png`. Item/Entry/name
continue to identify the selected original, while the byte source is the output
CAS hash and `Representation::Preview` retains the original CAS hash. Native Pair
reads use the existing fixed-version read cache. Web reads use the existing bounded RangeIO,
strict HTTP checks, pinned-hash ticket renewal and single shared I/O close.

Preview work uses the Library's existing 16-command queue and five-media budget.
Dropping a preview observer, changing the directory revision, closing the Original
or closing the Library signals cancellation without dropping accepted control work.
Before Accepted, Rust retains startup until rejection or an operation identity is
known. After Accepted it awaits `CancelAndWait` and the original stream, compares
their terminals and joins both. A matching Finished with normal EOF can settle a
race where the concurrent cancel finds an already released operation. NotFound
alone never proves cleanup. Transport loss retains the failure and any unconfirmed
cleanup; HTTP Client close still does not acknowledge remote cleanup.

Before invoking `preview_image`, release the old platform renderer's pixels,
textures and resident leases, and keep its backend close pump alive. Rust requests
and awaits the original Media close before opening the replacement. Waiting for
the replacement while retaining a lease needed by original close would deadlock.
An invalidated or detached request cannot deliver a late Preview; a late media
object is closed by the owned Library worker. Closing the Library joins preview
control and all media before the existing cache/RangeIO/Client shutdown sequence.
The first failure and its bounded cleanup group remain in `LibraryCloseReport`.

`tests/library_preview_contract.rs` adds independent source contracts. Default
cases use real SQLite/CAS and authenticated loopback Connect, with a failure-only
control peer for deterministic cancellation barriers; it never emits Ready. The
NotFound race cases hold EOF after Finished and distinguish a normal terminal
from a failed trailer, preserving unconfirmed cleanup in the latter case.
Ignored cases require explicit `WEFT_M13_IMAGE`, `WEFT_M13_DERIVE_EXECUTABLE`,
`WEFT_M13_VIPS` and `WEFT_M13_VIPSHEADER` paths and execute the real media derivation/Host service
for Local and portable Web backing. They check PNG bounds, fixed bytes, original
lineage, durable reuse and lease drain. They do not establish browser rendering,
NAS deployment, Apple display, source-resolution ROI or tile support. Central
compilation, generated bindings and actual platform runs remain separate evidence.

The explicit video path exports `probe_video(Original)`, the opaque
`TroveLibraryVideoProbe::streams()`, and `remote_remux(probe, actual_indices)`.
It uses the existing Library command/foreground/close and fixed-output Range paths;
Native Local without a trusted video Host capability returns Unsupported. Remote
receipts never become local derivation proofs. See
[the owned video control contract](src/library/remux/README.md) for cancellation,
actual track selection and presentation identity requirements.

## Media close-report contract

The direct Rust contracts in `tests/media.rs` use the generated UniFFI Record/Enum
lower/lift path around real session/backend/source cleanup. They cover ordered
backend and source errors (including equal Io errors), repeated ACK/close,
malformed report rejection before release, and a full cleanup list with omitted
detail. Local files also exercise explicit video selection, stale backend
reports and renewal cancellation. `tests/comic_consumption.rs` opens a synthetic
CBZ by default to cover stale pages and frames, strip geometry, admission and
resource drain. The two external corpus tests remain opt-in. The Library contracts
exercise both close observer orders, pruning, terminal aggregation, selection
ownership and thumbnail reaping without importing one report twice.

Image and archive public scalar close APIs preserve their shared MediaSession's
complete report. Scalar Library close methods project the first error classification;
see [Library close ownership](src/library/README.md).
