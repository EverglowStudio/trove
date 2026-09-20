# M08 image integration handoff

The image module is now registered and consumed by the M11 Web and Apple hosts.
Real generated declarations, pixel/close contracts and production UI observations
are recorded in the workspace M08/M11 acceptance documents. The handoff below
preserves the implementation boundary and the pre-integration evidence; statements
about pending host wiring describe that earlier checkpoint.

These files are independent candidates. They are **not connected to the M05
host/page yet** and have not been built or run by the M08 worker. M04/M05 are
published; M06 owns Apple video, M07 owns Web video, and M11 consumes these image
interfaces for UI assembly. M08 does not modify their existing host/model/page
or the FFI root and binding facade. The main agent registers the new module,
generates bindings, integrates hosts and runs acceptance.

## Additive shared/FFI boundary

Merge `weft-media/src/images/` plus its `lib.rs` module declaration and the
`imagesize`/metadata-only `tiff` manifest dependencies. M01's public API and
32 MiB compressed / 128 MiB decoded / 8 in-flight / 512 resident budgets stay
unchanged. Generate the lock centrally; the worker did not touch a lock/target.

Merge the new `trove-ffi/src/images.rs` and `images/types.rs`. The only existing
FFI root wiring, to be made by its owner, is:

```rust
pub mod images;
pub use images::*;
```

This adds `is_image_source`, `TroveImageSession`, `TroveImageWork` and the typed
`Image*` records/enums. It reuses the real `TroveMediaSession`, `TroveMediaLease`,
`MediaReadCancellation` and error conversions. No separate FFI crate, state RPC,
handwritten generated declarations or existing FFI signature change is needed.
The browser `bindings.ts` directly imports the generated module. The Apple
project's existing `Sources/**` glob includes `Sources/Images` after merge.

The main agent's 2026-09-20 WASM generation was inspected read-only. Its
`browser/index.d.ts` exposes `ready: Promise<ReadyApi>` with `trove_ffi`; the
component declarations preserve synchronous `openSource`, `readAt`,
`buffer.copyBytes`, `lease.finish`/`dispose`, and asynchronous read-task `wait`,
source read/renew/close and cancellation wait. They do not export `openFile`
or any M08 image type yet. The receipt's component declaration SHA-256 is
`f79ac24d5552a21cd845e2dbd291e2eefcdf5c38d7e4e7089166dc70d90d7e18`;
its successful generation covers the existing media surface, not M08.
M08's actual generated image imports remain pending central integration and
regeneration. Keep Apple's existing `native-file-bindings` flag for `openFile`;
the additive image exports are shared and do not need that feature.

## Frozen M11 consumption interface

The public definitions already exist in `crates/trove-ffi/src/images.rs` and
`images/types.rs`; there is no pending interface design or extra abstraction.
`TroveImageSession::open(Arc<TroveMediaSession>)` is synchronous and returns a
fallible owned session. `snapshot()` returns `ImageState`, `states()` returns
the typed coalescing stream, and asynchronous `probe()` returns `ImageState`.
Generated Apple/Web declarations are still a central integration prerequisite;
these source definitions are not a substitute generated facade.

`ImageMetadata` has exactly four fields: `width: u32`, `height: u32`,
`frame_count: u32`, `loop_count: Option<u32>`. Dimensions are after orientation;
loop count is total plays including the first, with `None` meaning infinite.
`ImageState.header` separately gives format, stored dimensions and actual
source layout. Metadata remains optional until the real decoder establishes it.
There is no public ICC-profile name, EXIF-orientation value, HDR capability or
measured frame-rate field in this stage.

The UI consumes `ImageState` directly and sends viewport/animation intent through
the existing `BrowserImagePipeline` / `AppleImagePipeline` methods. Both expose
`load`, `setView`, `setAnimating`, `tick`, and `close`; their owned `image` exposes
the state stream. Browser `dispose` follows close and stream cleanup. The backend
alone calls `configure`, `beginFrame`, `decoded` and `submitted`; UI must not
invent decoder metadata or submission receipts. `setView` on the pipeline both
changes the Rust plan and runs the actual decoder, unlike calling the FFI planner
alone. Existing source routing and close assembly are the remaining host work.

## Dispatch before attaching a backend

Keep the existing `createSource(api, input)` and its immutable File / bounded
same-origin strong-ETag Range adapter. M07 also supplies an explicit video
channel and an optional `bindSession` hook. Open a source-only media session,
bind it, then use the new Rust byte classifier before constructing `HtmlSurface`
or calling `attachBackend`:

```ts
const media = api.TroveMediaSession.openSource(source.callback);
source.bindSession?.(media);
if (await api.isImageSource(media)) {
  const pipeline = new BrowserImagePipeline(api, media, mount);
  // Store the pipeline immediately so selection changes can begin its close.
  const imageStates = pipeline.image.states();
  // The existing owner mirrors this typed stream into the image UI.
  await pipeline.setView({ width, height, zoom: 1, centerX: 0.5, centerY: 0.5 });
} else {
  // Return to the host's dispatch. Only its explicit video route attaches a
  // backend; an ordinary/unknown source remains source-only.
}
```

PNG/JPEG/GIF/TIFF are M08's present classification set. TIFF is recognized even
when the browser cannot decode it, so giant TIFF reaches an explicit image
derivative decision. Other containers remain the existing host's responsibility;
they are not claimed as supported by M08. `ImageSession` requires exclusive
source ownership; do not call `attachBackend`, synthesize an `Opened` report,
or issue video commands on its media session. A classifier read error follows
the normal source failure/close path; it must not fall through to video.
The image attachment has no backend-request stream. It must not enter the
video stream-failure path that drains `closeSurface` and reports `Worker Closed`.
That path remains owned by the video attachment; image cleanup uses the
pipeline's own close result.

For Apple, reuse M06's `MediaSelectionKind(url:)` routing hint: the `.image`
branch constructs and stores `AppleImagePipeline(media:)`, consumes
`pipeline.image.states()` and awaits `load()`. Its Rust probe and ImageIO open
establish actual format support; the URL hint alone makes no capability claim.
Mount its `imageView`, then call `setView` with measured physical dimensions.
`ImageIODecoder` is an actor, and the pipeline applies pixels on MainActor without
a suspension between generation validation and UIImage assignment. The minimal
owner-merged patch and lifecycle order are in
[`tools/images/apple-image-route.md`](../../../../tools/images/apple-image-route.md).

## M06 ownership boundary

M08 owns only `weft-media/src/images/`, its tests, and the required media-crate
manifest/module additions in the Weft worktree. It adds no shared Apple package
and has no reverse Weft-to-Trove dependency. M06's shared AVFoundation adapter
can stay independent of Trove; product FFI mapping belongs in its Trove adapter.

In Trove, M08 owns the new `crates/trove-ffi/src/images.rs` and `images/types.rs`,
`apps/apple/Sources/Images/{AppleImagePipeline,ImageIODecoder,AppleImageEvidence}.swift`,
`apps/web/src/images/`, and `tools/images/`. It leaves existing `MediaModel.swift`,
`MediaView.swift`, `TroveApp.swift`, web host/page/surface, FFI `lib.rs`/existing
types/resources, Cargo manifests/lock and generated bindings to their owners.
The Images files are a product-side decoder/pipeline, not the shared M06 module.

Both branches start with the existing source-only `TroveMediaSession`. Apple
uses `if selectionKind == .image` followed by `else if selectionKind == .video`;
the image branch never attaches a media backend and the video branch attaches
exactly one. Ordinary sources stay source-only. Image probe/open failures do
not select another backend. Existing M01/M04/M05 signatures remain stable.

## Image UI and lifecycle

- Render the actual `ImageState.phase`, metadata, frame index and source
  representation. `Submitted` means a real canvas/layer submission, not painted
  output or `Playing`. The media state may honestly remain `Opening`; it is the
  source/budget state, not an image display state. Use `image.states()` for UI.
- For `DerivativeRequired`, show source layout and `derivative.reason`:
  `TileReaderRequired` means real tiles but no current tile backend;
  `WholeDecodeLimit` means the current whole-image path is too costly;
  `EncodedInputLimit` means input exceeds 8 MiB;
  `MetadataOutsideProbe` means metadata exceeded the 256 KiB read allowance.
  Display an explicit derivation requirement; M10 produces the actual output.
  Never start derivation, flatten an original, or advertise ROI from this receipt.
- Current derivative requests contain a full stored-image rectangle or no
  region, before orientation is known. Both map only to M10's frame-zero
  `Thumbnail { max_edge: 1024 }` recipe; they are not local oriented tile ROIs.
  A real P12 Ready result and verified original CAS are prerequisites for that
  product connection. The existing image path does not submit jobs, replace
  sources automatically, or assemble tiles. M09 Versioned page sources are not
  already CAS inputs.
- Physical output dimensions come from ResizeObserver size times device pixel
  ratio (UIKit points times scale), within 1...4096. Pass the user's zoom and
  normalized source center to `setView`. Rust coalesces requests, performs fit
  first, chooses visible detail and rejects old results. No page-side fit/frame
  queue is required. Detail is a crop of a bounded whole-image decode, not ROI.
- A single existing-host RAF/CADisplayLink feeds `tick(timestamp)` while active.
  `setAnimating(true/false)` is Rust intent; hosts must not increment frame
  indices. `tick` uses the real monotonic clock, not fabricated presentation
  events. Pause animation when the host is suspended.
- On selection change/unmount, stop the host clock and call `pipeline.close()`.
  It begins Rust cancellation immediately, awaits real input/decode operations,
  destroys decoder/bitmaps/surfaces, releases their handles, then awaits
  `image.close()`. **Never await media.close first while holding image resources.**
  Let image/media state streams drain to Closed, stop/dispose stream consumers,
  call browser `pipeline.dispose()`, then `media.dispose()` and discard the
  source wrapper. Swift releases image/media references after its close returns.
  A close failure is retained and must remain visible; cleanup still releases
  platform resources. Fast switching must await the previous close before
  dropping the previous source scope.

## Concrete backend scope

Ordinary admitted images are at most 8 MiB encoded and 4,194,304 stored pixels.
ImageIO uses orientation-transformed thumbnails, then an RGBA8 sRGB CGContext
for the visible region. Alpha stays premultiplied in that surface. ImageIO
rejects source depth greater than 8. Browser stills use orientation-aware
`createImageBitmap`; output is an alpha-preserving sRGB canvas. GIF uses actual
WebCodecs ImageDecoder support, otherwise typed Unsupported. PNG/APNG and TIFF
use only frame zero in this stage. No HDR/wide-gamut fidelity claim is made.

Rust limits retained frame work to the current surface plus one candidate,
including cancelled work. Browser stills additionally retain one separately
budgeted source bitmap. Each GIF candidate uses a fresh ImageDecoder, closed
after its actual decode; sequential reconstruction may cost CPU. ImageIO clears
the requested frame's source cache after decoding. Decoder-internal temporary
buffers and GPU allocations remain unknown and require actual process evidence.
Dropping JS references cannot guarantee immediate GC reclamation; budgets
describe explicit owned buffers/handles, while actual browser RSS is separate.
Neither large M02 TIFF is passed to a whole-image decoder. Inputs are referenced
at their original paths, never copied into this worktree.

## Central acceptance commands (prepared, not executed here)

From the **integrated Weft source**, after the main agent has updated the lock
for the two new metadata dependencies, using the existing central cache:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p weft-media --test images_contract
WEFT_IMAGE_FIXTURE_ROOT=$WORKSPACE/.artifacts/media-fixtures/m02-synthetic-v1 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p weft-media --test images_fixtures m02_real_image_headers_and_large_layouts -- --exact --ignored --nocapture
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked -p weft-media --target wasm32-unknown-unknown --tests
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked -p weft-media --all-targets --no-deps -- -D warnings
```

The first file contains eleven planning/lifetime contracts, not simulated image
playback. The second is one explicitly selected real M02 source/header test for
all seven image inputs, including the **tail IFD** in the tiled TIFF. It performs
no image decoding. Those two test files are native-only; the WASM command checks
module compatibility and does not run their contracts in a browser.

From **integrated Trove**, after the owner registers the additive image FFI,
pins the complete published Weft source and updates the lock centrally, the
existing real generation/build entry points are:

```sh
: "${TROVE_WEB_TARGET:?Set the existing centrally assigned Cargo cache}"
python3 tools/web-bindings.py --offline build --target-dir "$TROVE_WEB_TARGET"
bun run web:typecheck
bun run web:build
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

These are main-agent commands, not worker actions. Required tools, dependencies,
Rust targets and browser must already exist. The Apple generator already passes
`native-file-bindings`; do not add that native-only export to the WASM surface.
Each platform command belongs in the central serial queue. Generation/build
does not establish decoder correctness, visible output or runtime memory.

After the real web route is integrated, expose this optional observation hook
from that route (development acceptance only):

```ts
import { imageEvidence } from "./images/evidence.ts";
if (import.meta.env.MODE === "contract") {
  window.__troveImages = imageEvidence(pipeline);
}
// Keep the completed hook until the next selection so close accounting is inspectable.
```

Build the real host with its contract-only observation hook, then start its
preview from Trove in one terminal:

```sh
bun run --cwd apps/web build:contract
bun run --cwd apps/web preview:contract --port 4195
```

After that preview is listening, run the actual image scenarios in another
terminal, also from Trove:

```sh
node tools/images/browser-evidence.mjs http://127.0.0.1:4195 $WORKSPACE/.artifacts/media-fixtures/m02-synthetic-v1 $WORKSPACE/.artifacts/m08/browser
```

The runner requires the existing `Choose media files` control and real RAF
wiring. It checks actual canvas quadrant readbacks (orientation, alpha, sRGB),
real GIF frame changes, rapid zoom/file switch, close/drain, giant-source
decisions, Rust budgets and Chromium process RSS. It saves screenshots for
separate visual inspection and a JSON report, including failure evidence.
Missing bindings, route, hook, codec, or clock cause failure; no fallback mock
is created. Existing Playwright must already be installed centrally.

For the real Apple host, feed the same seven files through the existing picker
(Catalyst can read the original large paths without copying). Use the same
512x512 physical viewport, zoom/pan bursts, animation, selection change and
close-during-decode sequence. At source-open / first submission / detail /
animation / close checkpoints, have the existing debug entry save
`AppleImageEvidence.capture(pipeline)` under `.artifacts/m08/apple`. It reads the
actual sRGB CGImage, resource reservations and process RSS. Use sim-use or the
existing simulator tooling to capture the actual visible screen as a distinct
artifact. CPU readback is not a substitute for that screen inspection.

```sh
python3 tools/images/sample-process-rss.py --pid <real-app-pid> --seconds 30 --output $WORKSPACE/.artifacts/m08/apple/rss.csv
```

M02 quadrant oracle: TL red (220,32,32), TR green (32,200,32), BL blue (32,64,220),
BR yellow (230,210,32). Orientation-6 displays blue/red/yellow/green with metadata
360x640; allow JPEG rounding. Alpha quadrants are 0/64/128/255; Apple readbacks
are premultiplied, browser getImageData is unpremultiplied. GIF is 8 frames at
80 ms, infinite looping. Record actual device/OS/browser/revision, decoder and
input SHA, first-preview latency, peak observed RSS, cancellation and return-to-
zero resources. No run, low-RSS threshold, screen paint, animation FPS, iOS
device capability, or full host integration has been verified by this worker.
`firstDecodeLatencyMs` and `firstSubmissionLatencyMs` start at pipeline
construction and end at actual decoder return / canvas or layer submission;
they include source probing/assembly but exclude earlier source dispatch and
are not first-painted-frame measurements.
