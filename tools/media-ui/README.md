# M11 media UI consumption

This candidate adds product UI to the frozen M06/M07/M08 consumers and the real
M09 `weft-archive` crate. It has not been built, typechecked or run by the UI
worker. The coordinator owns dependency pins, root registration, generated
bindings, builds, execution evidence and the single M11 review.

## Shared interface and central wiring

`crates/trove-ffi/src/comics.rs` and `comics/types.rs` are the new shared API:

- `TroveComicSession.open(media, format)` admits the actual M09 archive.
- `info`, `snapshot`, `states`, `indexPage`, `pageInfo`, `setLayout`, `goTo`,
  `turn`, `setStripWindow`, `openPage`, `budget` and `close` delegate to M09.
- `TroveComicPage.media()` supplies the source-only page media directly to the
  existing M08 pipeline. `info`, `cost` and `generation` expose its real receipt.
- Records/enums are `ComicFormat`, `ComicAccess`, `ComicAvailability`,
  `ComicMode`, `ComicDirection`, `ComicTurn`, `ComicInfo`, `ComicPageInfo`,
  `ComicCursor`, `ComicIndexPage`, `ComicReadCost` and `ComicReaderState`.
  `ComicError` preserves every current archive limit and underlying media error
  category. No archive scheduling, decoded pixels or encoded page copies are
  implemented in TypeScript/Swift or sent through this new FFI.

The coordinator must add `weft-archive` from the same exact Git source/revision as
`weft-media` to workspace dependencies and `trove-ffi`, then register
`mod comics; pub use comics::*;` in the root FFI library. Preserve the M08 images
registration. Enable `weft-archive/native-libarchive` only for the Apple binding
feature (`native-file-bindings`), never the default/WASM build. The published
Weft revision supplied for this integration is
`86f3d2204c1cb97570a6793ebf5bd7c46d514ea5`. The worker did not edit manifests,
locks, root exports, generated bindings or any frozen backend.

Web facade modules re-export actual generated declarations; they do not define
replacement FFI types. Swift uses the same generated `TroveFfiApple` package.
The existing Apple `Sources/**` / `Tests/**` globs include the new Reader sources
and `MediaUIContracts` in the existing test target; no extra project is needed.

## Ownership and bounded UI

The Web host performs `openSource -> bindSession -> isImageSource` before any
video backend attachment. Explicit archive extensions route to M09. Image file
hints also route truncated image inputs to the real M08 probe, preserving its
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
M09's encoded reads. Late `openPage` results close their media and release the
page handle. The release order is: stop observers/clocks; begin image close;
await actual decoder/input/pixel drain; finish ImageSession close and state
consumers; close page media and release page handles; after **all** pages drain,
close archive; finish parent media/streams. Apple uses ARC for generated handles;
Web calls dispose only after drain. Genuine close failures are retained.

Selected files display four rows/thumbnails per page. A new thumbnail batch waits
for the previous batch's actual close. Thumbnails use M08 and retain no extra
bitmap cache. Comic index UI requests eight metadata entries; page mode retains
one image, double mode two, and the measured strip window at most three. Strip
cells each occupy one viewport height with virtual spacers. M09 controls natural
order, logical forward/backward, RTL spread order and page read admission; the
UI opens visible pages serially, with no speculative queue or full extraction.
The M09 public limits remain unchanged (including at most eight pages in a
Rust strip window, two archive page jobs, four encoded cache pages / 16 MiB and
8 MiB encoded per page).

The selected file list is local selection metadata, not a directory catalogue.
M09 has no independent directory page source; no Directory/ArchiveSession shim
is introduced. That connection belongs to M12/platform work.

## Candidate support matrix

All entries below describe source paths prepared for central execution, **not
passed M11 runtime results**.

| Input / interaction | Web | Apple | Evidence boundary |
| --- | --- | --- | --- |
| PNG/JPEG, orientation, alpha, ICC | Frozen bitmap/canvas pipeline | Frozen ImageIO/UIImageView pipeline | Web RGB/orientation/alpha/ICC pixels; Apple orientation/alpha contracts; actual screenshots still required |
| GIF | Real ImageDecoder + RAF when the browser exposes it; otherwise typed Unsupported | ImageIO + CADisplayLink | New contracts compare frame-specific white marker pixels, not just frame counters |
| Small TIFF | Explicit Unsupported | Existing ImageIO whole-image path | Not expanded by M11; record actual sample/platform result |
| Large / tiled image | Real DerivativeRequired with reason | Same | No M10 service connection or ROI tile reader; no pretend original decode |
| CBZ/ZIP | Actual M09 index/page source and M08 pixels | Same | Natural order, double/RTL, strip and drain; Web includes damaged page |
| RAR/CBR/7z | Typed ComicError.Unsupported before video attachment | Actual libarchive, Apple feature only | Native solid RAR5 / 7z fixtures; SequentialReplay and unknown decoder scratch retained |
| Selected files | Four rows and real image thumbnails per UI page | Same | Video/archive thumbnails remain file icons; no directory source |
| Video | Existing M07 backend and track/rate/seek/close UI; selected WebVTT sidecars | Existing M06 AVFoundation controls | Codec/container support remains the actual backend matrix; original MKV is not claimed supported by Apple |

The table above preserves the original M11 preparation scope. Apple now uses
the libmpv/ANGLE path; the minimum Catalyst/Simulator loop and remaining video
matrix are recorded in the [current Apple video notes](../../apps/apple/VIDEO.md).
Historical AVFoundation results are not reused as libmpv playback evidence.

M08 admits whole images only within 8 MiB encoded input and 4,194,304 stored
pixels. Per-session accounting is not a browser/app process memory bound;
thumbnail and page sessions have separate budgets. Decoder scratch, GPU memory,
process RSS, physical display timing, million-entry scrolling and mixed-load
performance are not established by these contracts.

The two accepted M08 P2 items remain backlog: a valid high-output combination can
request 129 MiB against the 128 MiB decoded budget and stay Busy; the old M08
animation script lacks feature-pixel assertions. M11 preserves the real Busy and
ImageState behavior. Its new GIF contracts add pixel evidence for their specific
UI path without modifying or reopening M08. No CAS/NAS/FSKit, management UI,
directory scheduler or derivation service is added.

The interaction references read before implementation were the workspace's
`refer/media/FlowVision` large image view, `refer/media/OpenComic/scripts/reading.js`
and `reading/double-page.js`, plus the existing `siuper-core` React/Bun/Vite UI.
Actual M08 pipeline files, M06 `VIDEO.md`, M07 host/backend and M09 public Rust
source take precedence over names in older planning documents.

## Authorized mapping of the original 18 browser contracts

Only the image-affected assertions in `media.spec.ts` and `switching.spec.ts`
change. The unchanged `closed` helper still requires terminal Closed, source
closed with zero active reads, all compressed/decoded/in-flight/resources zero,
no live surface/object URL and an enabled file picker. Existing 60-second test /
10-second assertion timeouts are unchanged.

| Original test name | Old image meaning -> M11 product meaning | Preserved / stronger checks |
| --- | --- | --- |
| `actual WASM opens an immutable image, closes, and reopens without retained resources` | Media Ready + complete HTML img -> ImageState Submitted + visible canvas, matching submitted generation, actual four RGB quadrant pixels, null media capabilities | Three opens/closes, source identity/representation, actual bounded reads, screenshot, all drain checks, no page errors |
| `real HTTP ranges keep their version and Blob reservation until surface disposal` | Single Blob byte reservation -> exact M08 input reservation `3 * encoded_size + 2 MiB`, decoded allocation and live resource; new title uses `image reservations` | ETag, exact Range/206, read bounds, real pixels, resource retention until close and complete zero drain |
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
being requested. All M07 fixtures/specs, including `video-eof.spec.ts`, are
unchanged. M07's earlier 18-case evidence describes the pre-M11 stage and remains
historical evidence; this new product routing requires its own central run.

## Central commands (not executed by the worker)

Run from the integrated Trove root after pin/lib/dependency coordination, using
the main agent's existing dependency installation and shared cache. Do not run
these in the UI worktree or beside another build/sampling job. `WEFT_WORKSPACE`
and `CARGO_TARGET_DIR` below must already name the coordinator's actual paths.

```sh
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
export TROVE_MEDIA_CORPUS="$WEFT_WORKSPACE/.artifacts/media-fixtures/m02-synthetic-v1"
export TROVE_M11_NATIVE_ARCHIVES="$WEFT_WORKSPACE/refer/media/komga/komga/src/test/resources/archives"
cargo test --locked -p trove-ffi --test comic_consumption -- --ignored --test-threads=1
python3 tools/web-bindings.py --offline build --target-dir "$CARGO_TARGET_DIR"
bun run web:typecheck
bun run --cwd apps/web build:contract
bun run --cwd apps/web test:browser media-ui.spec.ts media.spec.ts switching.spec.ts source-errors.spec.ts error-fields.spec.ts
```

That browser invocation contains ten new M11 tests and all original eighteen,
on the actual Chrome project. It verifies the served WASM hash against the
generated receipt. The Rust invocation contains two real CBZ FFI tests: typed
navigation/source admission and close waiting for actual page release. They do
not claim pixel evidence. Missing original fixtures cause failures, not skips.

For the changed host's M07 regression, use its frozen files in the same central
contract build; the long case retains its real 300-second interval and existing
380-second timeout. This does not reopen the M07 review.

```sh
bun run --cwd apps/web test:browser video.spec.ts video-review.spec.ts video-eof.spec.ts
bun run --cwd apps/web test:browser video-renewal-long.spec.ts
bun run web:build
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

Production build is separate from the contract build. Preserve M07's existing
Chrome/Safari EOF->seek->replay->close evidence and repeat the affected product
interaction on the integrated host as the coordinator schedules it.

For Apple, stage the original M02 manifest plus `image/orientation-6.jpg`,
`image/alpha.png`, `image/animation.gif` and `comic/pages.cbz` under the test host's
Documents/M11 directory. Copy original Komga `rar5-solid.rar` and `7zip.7z` into
its `native/` child. The XCTest fixture loader also accepts an explicitly
propagated `TROVE_M11_CORPUS` environment path; do not assume a shell environment
variable is automatically propagated to a simulator test process. Use the
existing simulator install/container commands in `apps/apple/README.md` to find
the actual app data container. Do not copy the corpus into source control.

The original manifest SHA-256 is
`13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7`.
Apple contracts verify each M02 sample against its manifest and the native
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
full test scheme is the command above without `-only-testing`; its frozen M06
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
of physical display timing, hardware decoding, RSS bounds or final M12 product
storage integration follows from these prepared contracts.
