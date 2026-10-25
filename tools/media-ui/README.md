# Media UI contracts and support matrix

The product UI consumes the Apple and Web video backends, image pipeline and
`weft-archive` crate. The original integration notes below describe the tested
ownership boundaries and historical validation scope. A source change alone does
not establish a new build, platform run or supported format.

## Shared interface and central wiring

`crates/trove-ffi/src/comics.rs` and `comics/types.rs` are the new shared API:

- `TroveComicSession.open(media, format)` admits the actual archive.
- `info`, `snapshot`, `states`, `indexPage`, `pageInfo`, `setLayout`, `goTo`,
  `turn`, `setStripWindow`, `openPage`, `budget` and `close` delegate to archive reader.
- `TroveComicPage.media()` supplies the source-only page media directly to the
  existing image pipeline. `info`, `cost` and `generation` expose its real receipt.
- Records/enums are `ComicFormat`, `ComicAccess`, `ComicAvailability`,
  `ComicMode`, `ComicDirection`, `ComicTurn`, `ComicInfo`, `ComicPageInfo`,
  `ComicCursor`, `ComicIndexPage`, `ComicReadCost` and `ComicReaderState`.
  `ComicError` preserves every current archive limit and underlying media error
  category. No archive scheduling, decoded pixels or encoded page copies are
  implemented in TypeScript/Swift or sent through this new FFI.

The root Cargo manifest and `trove-ffi` consume `weft-archive` and `weft-media`
from the same fixed Weft revision. The FFI library registers the comics and image
exports. `weft-archive/native-libarchive` is enabled only for the Apple binding
feature (`native-file-bindings`), never the default/WASM build. The original
integration used Weft `86f3d2204c1cb97570a6793ebf5bd7c46d514ea5`;
use the current checked-in dependency graph for new builds.

Web facade modules re-export actual generated declarations; they do not define
replacement FFI types. Swift uses the same generated `TroveFfiApple` package.
The existing Apple `Sources/**` / `Tests/**` globs include the new Reader sources
and `MediaUIContracts` in the existing test target; no extra project is needed.

## Ownership and bounded UI

The Web host performs `openSource -> bindSession -> isImageSource` before any
video backend attachment. Explicit archive extensions route to archive reader. Image file
hints also route truncated image inputs to the real image pipeline probe, preserving its
typed error. A failed classifier remains attached to its own source for close;
Close cancels a pending classifier read before awaiting dispatch. Video keeps
the existing backend stream, typed failure and real Closed acknowledgement.

Image views own platform surfaces, ResizeObserver/layout measurement and a real
RAF/CADisplayLink clock. Rust owns ImageState, zoom regions, generation, frame
selection, admission and accounting. No Image Opened/MediaState.kind or
HTMLImageElement is fabricated. Viewport dimensions are physical pixels, capped
at 4096, zoom 1–8 and normalized pan 0–1. A submitted receipt alone is not evidence
that a screen was painted.

Archive generation, page media source generation and image generation are three
separate domains. A navigation immediately fences old image owners as well as
archive reader's encoded reads. Late `openPage` results close their media and release the
page handle. The release order is: stop observers/clocks; begin image close;
await actual decoder/input/pixel drain; finish ImageSession close and state
consumers; close page media and release page handles; after **all** pages drain,
close archive; finish parent media/streams. Apple uses ARC for generated handles;
Web calls dispose only after drain. Genuine close failures are retained.

Selected files display four rows/thumbnails per page. A new thumbnail batch waits
for the previous batch's actual close. Thumbnails use image pipeline and retain no extra
bitmap cache. Comic index UI requests eight metadata entries; page mode retains
one image, double mode two, and the measured strip window at most three. Strip
cells each occupy one viewport height with virtual spacers. The archive reader controls natural
order, logical forward/backward, RTL spread order and page read admission; the
UI opens visible pages serially, with no speculative queue or full extraction.
The archive reader public limits remain unchanged (including at most eight pages in a
Rust strip window, two archive page jobs, four encoded cache pages / 16 MiB and
8 MiB encoded per page).

The selected file list is local selection metadata, not a directory catalogue.
archive reader has no independent directory page source; no Directory/ArchiveSession shim
is introduced. That connection belongs to Library media/platform work.

## Candidate support matrix

All entries below describe source paths prepared for central execution, **not
passed media UI runtime results**.

| Input / interaction | Web | Apple | Evidence boundary |
| --- | --- | --- | --- |
| PNG/JPEG, orientation, alpha, ICC | Frozen bitmap/canvas pipeline | Frozen ImageIO/UIImageView pipeline | Web RGB/orientation/alpha/ICC pixels; Apple orientation/alpha contracts; actual screenshots still required |
| GIF | Real ImageDecoder + RAF when the browser exposes it; otherwise typed Unsupported | ImageIO + CADisplayLink | New contracts compare frame-specific white marker pixels, not just frame counters |
| Small TIFF | Explicit Unsupported | Existing ImageIO whole-image path | Not expanded by media UI; record actual sample/platform result |
| Large / tiled image | Real DerivativeRequired with reason | Same | No media derivation service connection or ROI tile reader; no pretend original decode |
| CBZ/ZIP | Actual archive reader index/page source and image pipeline pixels | Same | Natural order, double/RTL, strip and drain; Web includes damaged page |
| RAR/CBR/7z | Typed ComicError.Unsupported before video attachment | Actual libarchive, Apple feature only | Native solid RAR5 / 7z fixtures; SequentialReplay and unknown decoder scratch retained |
| Selected files | Four rows and real image thumbnails per UI page | Same | Video/archive thumbnails remain file icons; no directory source |
| Video | Existing Web video backend and track/rate/seek/close UI; selected WebVTT sidecars | Existing Apple video AVFoundation controls | Codec/container support remains the actual backend matrix; original MKV is not claimed supported by Apple |

The table above preserves the original media UI preparation scope. Apple now uses
the libmpv/ANGLE path; the minimum Catalyst/Simulator loop and remaining video
matrix are recorded in the [current Apple video notes](../../apps/apple/VIDEO.md).
Historical AVFoundation results are not reused as libmpv playback evidence.

The image pipeline admits whole images only within 8 MiB encoded input and 4,194,304 stored
pixels. Per-session accounting is not a browser/app process memory bound;
thumbnail and page sessions have separate budgets. Decoder scratch, GPU memory,
process RSS, physical display timing, million-entry scrolling and mixed-load
performance are not established by these contracts.

The two accepted image pipeline P2 items remain backlog: a valid high-output combination can
request 129 MiB against the 128 MiB decoded budget and stay Busy; the old image pipeline
animation script lacks feature-pixel assertions. The media UI preserves the real Busy and
ImageState behavior. Its new GIF contracts add pixel evidence for their specific
UI path without modifying or reopening image pipeline. No CAS/NAS/FSKit, management UI,
directory scheduler or derivation service is added.

The interaction references included FlowVision's large image view,
OpenComic's reading and double-page UI, and an existing React/Bun/Vite UI.
Those research copies are not build or runtime dependencies.
Actual image pipeline files, Apple video `VIDEO.md`, Web video host/backend and archive reader public Rust
source take precedence over names in older planning documents.

## Authorized mapping of the original 18 browser contracts

Only the image-affected assertions in `media.spec.ts` and `switching.spec.ts`
change. The unchanged `closed` helper still requires terminal Closed, source
closed with zero active reads, all compressed/decoded/in-flight/resources zero,
no live surface/object URL and an enabled file picker. Existing 60-second test /
10-second assertion timeouts are unchanged.

| Original test name | Old image meaning -> media UI product meaning | Preserved / stronger checks |
| --- | --- | --- |
| `actual WASM opens an immutable image, closes, and reopens without retained resources` | Media Ready + complete HTML img -> ImageState Submitted + visible canvas, matching submitted generation, actual four RGB quadrant pixels, null media capabilities | Three opens/closes, source identity/representation, actual bounded reads, screenshot, all drain checks, no page errors |
| `real HTTP ranges keep their version and Blob reservation until surface disposal` | Single Blob byte reservation -> exact image pipeline input reservation `3 * encoded_size + 2 MiB`, decoded allocation and live resource; new title uses `image reservations` | ETag, exact Range/206, read bounds, real pixels, resource retention until close and complete zero drain |
| `HTTP changed fails without using a different version or following redirects` | No img/video -> no canvas/video | Existing failure, no redirected request, non-null real close cause and all drain checks unchanged |
| `HTTP wrong-range fails without using a different version or following redirects` | Same surface mapping | Same original failure, redirect and close assertions |
| `HTTP redirect fails without using a different version or following redirects` | Same surface mapping | Same original failure, redirect and close assertions |
| `corrupt input exposes a Rust failure and a 320px viewport remains usable` | Browser decode Backend in MediaState -> real header probe Integrity in ImageState | Error remains an actual generated MediaError; same typed cause survives close, 320px width, valid image reopen with pixels and screenshot, final zero drain |
| `Open files switches active image to video after a sidebar reopen` | img identity/kind -> canvas pixels and source-only image | Live replacement, detached old DOM/no src, old canvas size zero, generated handle UseAfterDispose, real video frames, no alerts/errors, close/reopen and final drain |
| `Open files switches active video to image after a sidebar reopen` | Same image mapping | Same old video detachment, real video observations, isolation/disposal and drain; new image pixels required |
| `replacing failed media preserves its real close error while the new image opens` | Old image Backend -> actual ImageState Integrity | Previous close error remains visible while the new real image opens, followed by successful close with no new close error |

The original video test inside `media.spec.ts`, the outstanding Range cancellation
test, all four `source-errors.spec.ts` cases and all three
`error-fields.spec.ts` cases are unchanged. No source/error-field exception is
being requested. All Web video fixtures/specs, including `video-eof.spec.ts`, are
unchanged. Web video's earlier 18-case evidence describes the pre-media UI stage and remains
historical evidence; this new product routing requires its own central run.

## Validation commands

Run from the Trove repository root with dependencies installed and the actual
bindings generated. Set `TROVE_MEDIA_CORPUS` to the prepared corpus containing
`manifest.json`, `TROVE_M11_NATIVE_ARCHIVES` to the original Komga archive fixtures
and `CARGO_TARGET_DIR` to an absolute Cargo target directory. These external
fixture inputs are not shipped in Trove. Do not share that cache with a concurrent
build or take performance samples during compilation.

```sh
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
: "${TROVE_MEDIA_CORPUS:?Set the prepared media corpus directory}"
export TROVE_MEDIA_CORPUS
export CARGO_TARGET_DIR="$PWD/target"
: "${TROVE_M11_NATIVE_ARCHIVES:?Set the prepared Komga archive fixture directory}"
export TROVE_M11_NATIVE_ARCHIVES
cargo test --locked -p trove-ffi --test comic_consumption -- --ignored --test-threads=1
python3 tools/web-bindings.py --offline build --target-dir "$CARGO_TARGET_DIR"
bun run web:typecheck
bun run --cwd apps/web build:contract
bun run --cwd apps/web test:browser media-ui.spec.ts media.spec.ts switching.spec.ts source-errors.spec.ts error-fields.spec.ts
```

That browser invocation contains ten new media UI tests and all original eighteen,
on the actual Chrome project. It verifies the served WASM hash against the
generated receipt. The Rust invocation contains two real CBZ FFI tests: typed
navigation/source admission and close waiting for actual page release. They do
not claim pixel evidence. Missing original fixtures cause failures, not skips.

For the changed host's Web video regression, use its frozen files in the same central
contract build; the long case retains its real 300-second interval and existing
380-second timeout. This does not reopen the Web video review.

```sh
bun run --cwd apps/web test:browser video.spec.ts video-review.spec.ts video-eof.spec.ts
bun run --cwd apps/web test:browser video-renewal-long.spec.ts
bun run web:build
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

Production build is separate from the contract build. Preserve Web video's existing
Chrome/Safari EOF->seek->replay->close evidence and repeat the affected product
interaction on the integrated host as the coordinator schedules it.

For Apple, stage the original media fixture manifest plus `image/orientation-6.jpg`,
`image/alpha.png`, `image/animation.gif` and `comic/pages.cbz` under the test host's
Documents/M11 directory. Copy original Komga `rar5-solid.rar` and `7zip.7z` into
its `native/` child. The XCTest fixture loader also accepts an explicitly
propagated `TROVE_M11_CORPUS` environment path; do not assume a shell environment
variable is automatically propagated to a simulator test process. Use the
existing simulator install/container commands in `apps/apple/README.md` to find
the actual app data container. Do not copy the corpus into source control.

The original manifest SHA-256 is
`13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7`.
Apple contracts verify each media fixture sample against its manifest and the native
archives against these independent fixed hashes:

- solid RAR5: `86d2d9caa117704c4592e53b2b467462d01da480582790df9756abda5d74e468`
- 7z: `2e3d18828cbcdda1891f8ca287d4ec93cddc0051d2bfb1f9dbe19d92582a6200`

After fixture staging and project generation:

```sh
xcodebuild -workspace apps/apple/Trove.xcworkspace -scheme TroveVideoContracts \
  -configuration Debug -destination "platform=iOS Simulator,id=$TROVE_SIMULATOR" \
  -derivedDataPath apps/apple/.build/DerivedData-video-tests -jobs 2 \
  -parallel-testing-enabled NO -maximum-concurrent-test-simulator-destinations 1 \
  -test-timeouts-enabled YES -default-test-execution-time-allowance 60 \
  -only-testing:TroveVideoTests/MediaUIContracts \
  CODE_SIGNING_ALLOWED=NO CODE_SIGNING_REQUIRED=NO test
```

The six new XCTest methods retain 15-second predicate deadlines. They mount real
UI owners and inspect actual surfaces, pixels, navigation and drain. The model
selection/background method calls product methods programmatically; it is not
evidence of a system picker or an actual OS background transition. The existing
full test scheme is the command above without `-only-testing`; its frozen Apple video
contracts still need the coordinator's affected-host regression decision.

## Actual UI observation still required

Install/launch the prepared simulator and Catalyst products using the existing
Apple README. Stage picker fixtures in the coordinator's isolated FileProvider
location and select through the real system picker (`trove.choose`). Capture
screens after each action and inspect actual image content, never only state.

- Image: orientation, alpha checker/background, animation frames; pinch/slider
  `trove.image-zoom`, pan and `trove.image-fit`; rapid replacement, close/reopen.
- Files: select at least five files, use `trove.files-next` and
  `trove.files-previous`; observe bounded thumbnails and close cleanup.
- Comic: actual CBZ and native archive; `trove.comic-layout`,
  `trove.comic-direction`, next/previous, jump and real strip scrolling; observe
  actual pages and damaged/unsupported content without synthetic success.
- Video: existing `trove.video-*` controls and source matrix from `VIDEO.md`;
  preserve actual errors where a format/track is unavailable.
- Lifecycle: `trove.close`, reopen, actual simulator background/foreground and
  Catalyst Quit. Record process/source identity, real typed states, visible
  surfaces and all relevant session budgets after drain. A locked/blocked host
  is a concrete runtime limitation, not a passed Catalyst result.

Keep generated receipts, exact commands/tool versions, source hashes, traces,
screenshots and xcresult in ignored `.artifacts/`. Report Chrome, Safari,
simulator, Catalyst compilation and actual UI observation separately. No claim
of physical display timing, hardware decoding, RSS bounds or final Library media product
storage integration follows from these prepared contracts.
