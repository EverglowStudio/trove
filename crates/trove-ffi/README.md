# Trove media bindings

`trove-ffi` is the shared UniFFI boundary for Apple and WASM hosts. It wraps the
actual `weft-media::MediaSession`, `ReadTask`, `ReadBuffer` and `ResourceLease`.
The Rust library owns desired/observed state, admission, generations, cancellation
and close. There is no decoder, invented playback event, JSON business protocol
or second host state machine in this crate.

## Frozen interface

The authoritative declarations are `src/lib.rs`, `src/types.rs`, `src/source.rs`
and `src/resources.rs`. Names below are Rust names; generated Swift/JS use the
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
- `renew_source().await`, `close().await -> Result<(), MediaError>`
- `TroveMediaReadTask.cancel()`; one-shot `wait().await -> Result<Arc<TroveMediaBuffer>, MediaError>`
- `TroveMediaBuffer.generation() -> u64`, `length() -> u32`, `copy_bytes() -> Result<Vec<u8>, MediaError>`
- `TroveMediaLease.generation() -> Result<u64, MediaError>`, `reserved_bytes() -> Result<u64, MediaError>`,
  `cancellation() -> Result<Arc<MediaReadCancellation>, MediaError>`, `ensure_current()`, `finish()`
- `MediaReadCancellation.is_cancelled() -> bool`, `cancelled().await -> ()`

DTOs mirror M01, including source representation/channel, actual observed state,
capabilities, work priority, budgets and typed errors. `MediaState.close_result`
is absent while pending, otherwise `MediaCloseResult { error: Option<MediaError> }`.
`BackendEvent::Closed { error: Option<MediaError> }` uses `None` for successful
cleanup. This is the only reshaping of the Rust nested `Result<(), MediaError>`.
Times are unsigned microseconds. JS uses `bigint` for `u64`; lengths use `number`.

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
**1 MiB**. Return exactly the requested bytes and the original pinned descriptor.
M01 checks both, including source identity/version/size. A host must finish or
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
Dispose each received cancellation **opaque object** in `finally` after its
read/renewal and cancellation observer have finished; this releases a token handle,
not the underlying operation's reservation. Swift uses ordinary ARC.

Throw/reject a generated **declared `MediaError`** from callbacks, not a string,
arbitrary JS Error or DOMException. The fixed generator represents declared errors
as `UniffiError` with `errorName`, `variant`, `data` and message; use its generated
error class to construct a variant: `new MediaError("read failed", "Io", null)`.
The generated declarations are authoritative for constructor syntax.
Catch platform exceptions at the source boundary and map
to `Io`, `SourceChanged`, `Cancelled` or `Unsupported` as appropriate, after drain.

## Resource lifetime and close

`copy_bytes` allocates a host-visible copy; it is not zero-copy. The real Rust
ReadBuffer stays charged until its wrapper is destroyed. Before copying, reserve
a separate compressed lease for the host allocation. Reserve enough for every
simultaneously live copy (for example chunks plus a constructed Blob); include
temporary FFI copy peaks in the host's bounded strategy. Release copied bytes,
object URLs, native surfaces and callback references before destroying the leases
that account for them. Keep the read-buffer handle through its copied-byte use.
JS `dispose()` on generated opaque objects is explicit and idempotent; Swift
releases the final strong reference. Garbage collection timing is not a budget
release guarantee. Budget figures describe admitted allocations, not process RSS.

`finish()` acknowledges actual completion and frees only an in-flight slot. It
keeps resident bytes charged even when it returns `Stale`/`Cancelled`. Call it when
work drains, and dispose the lease only after the allocation is no longer used.
Cancelling a read waiter may return `Cancelled` before the worker has drained;
the worker still retains its full reservation. `close().await` waits for that drain.
There is no cancellation-driven early refund. Each read waiter is consumable once;
another `wait` returns `InvalidInput`.

State streams are independent coalescing snapshots and do not retain the session.
Exactly one backend can attach. It must retain the session, execute full desired
requests and echo **both sequence and generation** with actual platform events.
To close, issue `MediaCommand::Close`, stop/drain the backend, dispose retained
buffers/leases, and report `BackendEvent::Closed` for the close request. Await
session close, drain/close streams and dispose the session. Do not await close
while retaining an allocation it must wait for. An unattached backend requires
no synthetic acknowledgment. No backend means no Ready/Playing report: M04's
native source-only host honestly remains Opening until close; M06 owns playback.

## Generation and validation

Apple orchestration lives in `tools/apple.py`; shared actual Cargo/source resolver
is `tools/apple_sources.py`. M05 owns `tools/web-bindings.py` and consumes the same
resolver after integration. Both invoke `tools/weft-bindgen` from the Weft checkout
actually selected by Cargo and verify the matching UniFFI gitlink/runtime/macros.
No fork checkout, generator copy or temporary probe is shipped in Trove.

Native, WASM, generated bindings and actual platform checks are run centrally by
the coordinating agent. Source preparation is not a passed compilation or runtime
claim. The root Cargo manifest pins the published M01-containing Weft revision; source receipts record its exact resolved runtime, macros and generator.

## Target-specific exports

Apple generation explicitly enables the `native-file-bindings` Cargo feature.
It exports the Unix `open_file` constructor; the ordinary Rust Unix method
remains available without that feature. Browser generation uses the default
feature set and exports `open_source` with the retained callback contract.
This keeps the native metadata and generated WASM host on the same available
API. The exported type/resource/source modules are public because the generated
Rust host invokes their canonical module paths. The root re-exports remain.
