# Production Library consumer

This module consumes the generated `TroveLibrary` API. Its source contract is
the Library media Rust `library.rs` / `library/web.rs` first slice. It does not define FFI
types, a Client, directory data, source descriptors, or a Ready result.

The application's authenticated bootstrap sets `window.__troveLibraryBootstrap`
before `main.tsx` runs, with `workspaceId`, the direct server `url`, and `token`.
`takeLibraryBootstrap()` removes this one-time global handoff. The values stay
in the browser host's memory for explicit reopening; they are never written to
storage, a query string, an artifact, or a log. There is no connection form or
automatic alternate route. With no bootstrap the Library entry says that a
connection is required; ordinary File selection and the existing channel UI
remain available. An application that already owns a Rust Client should use
the Rust `from_client` assembly instead of creating a second connection.

`WebLibraryHost` retains the generated Library and its normal state stream.
The panel renders just the current Rust snapshot; it neither accumulates pages
nor constructs cursors. Root, folder, next-page, refresh, and open actions call
Rust. Opening passes the complete Rust directory row to `openEntry`, preserving
the selected alias, exact hash and bigint size. The shared renderer slot is
claimed before awaiting a drain. Replacing a selection, closing its Library or
closing the surface invalidates pending attachments and drains late handles. The media
host consumes `TroveLibraryMedia.media()` and `info()` directly and retains the
wrapper through close. MIME is presentation metadata. Byte identity and channel
come from the media session, and sizes outside safe browser indexing are
rejected before attachment. A Library video has `file=null` and uses the
existing MSE reader; it is never replaced by a File, Blob download, or URL src.

`range-io.ts` performs only GET with Range/If-Match, the supplied capability URL,
an AbortController, and the actual response body. It stores no ticket or Item.
Each successful response retains at most one 256 KiB buffer. Raw headers and
body/cleanup errors go back to Rust; status, fixed version, expiry and renewal
remain Rust decisions. Non-206 bodies are cancelled without being collected.
Close stops admission, aborts active requests, and awaits body cancellation,
lock release, cancellation observers, disposal and pending operations. Repeated
close retains the first independent cleanup failure. Actual read errors and
HTTP facts survive cancellation. The I/O counters are Library-wide platform
observations; they are not a source descriptor or proof of Ready.

Library shutdown begins in Rust before browser renderer drain. Image/comic
resources close first; video retains its backend stream through real Closed.
Late unused media also closes. The Library state stream and wrapper are disposed
after the Library's retained close report arrives. Closing one media does not
close the shared range callback. Page exit starts this same path; browser
destruction cannot guarantee its asynchronous completion.

The central integrator must regenerate the real WASM bindings and add the
generated re-exports listed in the source-only handoff's `wiring.patch` before
type checking or running this consumer. This module has only static syntax
validation in the worker handoff. It does not claim Web/NAS playback, remote
derived Ready, thumbnails, FSKit, Apple parity, or Library media acceptance. The actual
production contracts and required external input are in
`../../e2e/library-support/README.md`.


## Captured image selection and ROI

The image action synchronously captures the live Original with the actual generated
`selectImage` API. `WebLibraryImage` owns its streams, ResizeObserver/DPR observer,
DOM and close futures. It never creates a business epoch, derivation queue, recipe,
source-identity cache or navigation state. Rust `setView` supplies the epoch;
`preparePreview`, `detail`, and `ensureCurrent` control actual output admission.
Visible directory thumbnails use the separate owner described below.

Original Closing starts the existing attachment's renderer drain directly, while
`preparePreview` is still pending. Its independent Media stream and the normal
backend pump remain alive through real close. An early Unsupported result leaves
the Original renderer alive. Return to original waits for the owned selection and
all PNG layers, then reopens the captured row's original hash and size explicitly.

Each returned PNG has one `BrowserImagePipeline` and private staging mount.
Decoding uses the PNG's complete output size at zoom 1; original-region geometry
is never fed into that decoder. The existing image pipeline admission, input/frame leases,
Fit then Detail sequence, and accounting are unchanged. Synchronous submission
hooks check actual Rust placement before drawing and again immediately before
attaching the completed layer. A source-validation deferral exits the render
loop without converting a Library error to a Media Backend failure.

The physical viewport is the real surface rectangle times actual DPR, rounded
and clamped to the existing 4096 bound. Rust placement is divided by that same DPR
only for CSS. Preview remains below Detail; an incomplete Fit of a larger PNG is
not shown as Detail. Canvas checkerboards prevent double alpha blending through
the underlying Preview. `resolutionLimited` is displayed from the actual output.

Closing hides layers, signals the selection, starts Original/PNG drains, and only
then waits for `ownedCancelAndWait`. Image/Media stream cancellation and handle
disposal follow real renderer and media drain. The Rust close report and platform
first/cleanup errors remain separately observable; dropping a stream is never
reported as remote settlement. `sourceValidationPending` prevents attachment;
list revision changes alone do not retire a selection.

The shared surface hooks and binding re-exports are delivered as a separate,
exact-baseline wiring patch. Source preparation has not run a browser, build or
typecheck. Runtime evidence must use the final coordinator binding receipt.

## Visible directory thumbnails

The directory now consumes the actual generated `LibraryView.thumbnails`,
`setVisibleThumbnails`, `thumbnail`, `closeThumbnails` and
`TroveLibraryThumbnail.ensureCurrent` declarations. This slice uses the
coordinator's `thumbnail-ts-declarations-01` receipt (fixed Weft `7fe76be`);
its declaration SHA256 is
`4efdc46184c2ba6fdfe24a677031b42bd911852ee6fe99e94210a95a0b1c287c`.

Stable cell mounts report actual clipped DOM visibility, including the directory
scrollport, page viewport, folded details and document visibility. Only four
visible image rows from the current Rust page are submitted, with complete
current entries and revision. A single measurement RAF coalesces platform
events; it is not an operation queue. Watch/phase changes consume the existing
Rust stream without resubmitting the same visible set. Failed rows need an
explicit retry or a new visible intent. Item/Entry pairs distinguish aliases;
neither React object identity nor JavaScript FFI wrapper identity is a version
proof. No previous pages, Original byte sources, recipes or UI epochs accumulate.

A file row is an image candidate when its MIME starts with `image/` or its
display name has an existing Web image extension (PNG, JPEG, GIF or TIFF,
case insensitive). The host and both thumbnail paths share that private routing
hint. This admits local-import provider originals with `application/octet-stream`; unknown names
without image MIME remain excluded. The complete original ItemFile is forwarded
unchanged. Rust still owns byte sniffing, source identity, errors and admission.
The pure `library-thumbnail-candidates.spec.ts` contracts cover this selection
boundary; they do not claim decoded pixels, Ready state or NAS execution.

Each returned PNG uses the existing `BrowserImagePipeline` with the actual cell
size times DPR, zoom 1 and centered fit. ImageState retains all admission and
decode accounting. Synchronous hooks check the Rust image work and then the
thumbnail output guard immediately before canvas submission, and recheck the
output and connected visible mount before attachment. Pending namespace
validation hides the pixels without closing an unchanged output. Resumption
comes from actual state/viewport events, not a retry loop. These small outputs
are directory previews and never replace the ROI Detail layer.

The existing Library stream and each Media stream keep pumping independently of
foreground open/Preview/Detail futures. Yielded/Closing immediately detaches the
real thumbnail element and starts decoder/lease drain. The returned output is
closed only with its renderer drain underway; state observers are cancelled and
disposed after actual closure. Rust alone owns the four desired targets, five
total reservations/live/draining slots and single Host operation. At most five
returned browser owners are retained while their final observer releases settle;
a later Ready getter is deferred until that cleanup, without starting new work.

Navigation, collapse, document hiding and Library close withdraw through that
same owned path. Full Library close also preserves the previous independent
Original and ROI drains. A source `VersionChanged` is retained as a row/output
guard error; it is not fabricated as a window cleanup failure when the actual
Rust close report succeeds. Platform first/cleanup failures remain separate.
Inspection retains only the latest five closed renderer snapshots, 32 cleanup
categories plus an omitted count, and fixed cumulative counters. These are
resource observations, not a global reservation census or process-memory bound.

The new direct browser contracts reuse the real five-image fixture and its
independent PNGs; see `../../e2e/library-support/README.md`. Existing ROI/Library media
contracts and the prior fixture source packages remain intact. This source
slice has not been typechecked, built, tested or run in a browser by its worker.
