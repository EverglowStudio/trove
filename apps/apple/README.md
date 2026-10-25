# Trove Apple media host

This SwiftUI host consumes the actual shared `trove-ffi` media session. Tuist
declares iPhone, iPad and Mac Catalyst destinations in one project. The page opens
a versioned native file, shows its Rust identity/size/state/budget, reads at most
256 KiB, explicitly releases bytes, and closes/reopens the source. The default
sample is 384 KiB and contains Unicode text; Choose File opens an actual selected
file under a retained security scope. A filesystem path is never a CAS hash.

Generic sources remain source-only and show Rust `Opening`. Images are routed
before backend attachment for image pipeline's exclusive ImageSession ownership. Video
attaches Weft's sole `MPVVideoBackend` and its ANGLE Metal `CAMetalLayer`, with
play/pause/seek/rate and track controls. Only actual backend observations advance
Rust playback state. See [video contracts, executed scope and central commands](VIDEO.md).
Format support follows the actual source and backend; hardware decode is not measured.

The app's `NSLocalNetworkUsageDescription` explains access to an existing paired
Library on the local network. Pairing and operating-system permission remain
separate; rebuilding the app does not reset or grant that permission.

## Browser Capture

The Capture controls are available only for an existing paired Library. The NAS
must already have its Browser provider, download route and separate Management
authorization configured. Pair access alone never grants Management permission;
the app requires that additional authorization before enabling Capture.

Local Library browsing and media remain available. The app does not configure a
local Browser provider, so it displays Capture as unavailable and offers no Local
enable control. Rust consumers can still use Local Capture with their existing
configured `TroveHost` through `TroveLibrary::from_host`.

Capture close retains the original Rust completion and its drain/error report,
then ends and joins the local observer. A worker failure or incomplete local drain
stays visible; ending observation does not cancel an already running NAS job or
prove that it completed.

## Lifetimes

Rust owns session state, generation, admission, cancellation, resources and close.
Swift owns only the selected URL, stream/read tasks, display receipts and platform
lifecycle. Reads retain the real Rust buffer plus a conservative separate lease
for Swift Data and one transient serialization copy. The reported SHA-256 is a
digest of the bytes actually returned, not a declaration that the file is CAS.
Release Bytes clears Data before releasing its buffer and host lease.

Open/close transitions are serialized and foreground changes coalesce. Closing
first sends Rust's Close command, cancels/drains the read waiter, releases held
bytes, awaits the Rust source and stream cleanup, and then ends security scope.
All cleanup is attempted after a prior failure. The Rust close result and host
errors remain visible. `.inactive` leaves the source open; `.background` requests
close with a finite UIKit background task, and `.active` requests reopening. A
background-time expiration is displayed as an error, not recorded as successful
cleanup. This does not provide background playback or guarantee forced shutdown.

On Catalyst the application's **Quit Trove / Command-Q** command awaits the same
cleanup before exiting. A cleanup error cancels that exit and stays visible. This
cooperative command is the quit acceptance path; force termination or OS process
termination cannot wait for asynchronous cleanup. iOS uses ordinary background
closure and exposes no programmatic Quit action.

The isolated sample lives at `Application Support/Trove/M04/<fixture>/source.txt`.
`-trove-fixture` accepts 1–64 ASCII letters/digits/dashes/underscores and defaults
to `local`. The file is created only if absent and is never overwritten on reopen.
Use a new identifier for the first validation launch, then reuse it for restart.
Chosen external files are not copied, deleted or modified; selection is in-memory.

The native source version includes inode, size, mtime and ctime. FileProvider may
change ctime after selection when it writes last-used metadata, even when bytes
are unchanged. A pinned session reports `SourceChanged` in that case; explicitly
close and reopen to observe the new version. The host does not silently retarget
an existing read. This is a stat observation, not a cryptographic content version.

## Central build

Run from the integrated Trove root after the coordinator publishes and pins the
MPV-containing Weft revision and updates the lockfile. All platform dependencies
must use that one full revision and the fixed native binary/header closure.
Source-only retirement changes require central build and runtime validation.

```sh
export CARGO_TARGET_DIR="$PWD/target"
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
cargo test --locked -p trove-ffi -j 2
python3 tools/apple.py --offline sources
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

Run these from the Trove root, serialized with other builds using this cache.
`bindings` builds the actual Weft `tools/weft-bindgen`, then invokes `artifacts
build --target apple --release --cargo-feature native-file-bindings --managed-layout` for `aarch64-apple-ios-sim` and
`aarch64-apple-ios-macabi`. Optional `bindings --device-slice` adds physical iOS.
Offline mode uses only cached dependencies; it never installs a missing target.
The generator is not copied or replaced by a prebuilt probe. Web host Web generation
imports the same `tools/apple_sources.py` resolver.

Apple bindings explicitly select the Rust release profile for all generated
slices. The generator executable's own debug profile and the Xcode app/XCTest
configuration are independent: a Debug XCTest host can use the same release
Rust package, and choosing Xcode Release does not rebuild Rust libraries.
Regenerate bindings before rebuilding consumers after changing the Rust profile;
keep earlier receipts labeled with the profile they actually used.

The generated package is `.artifacts/apple/bindings/artifacts/apple`, staged as a
symlink at `apps/apple/.build/RustPackage`. Source receipts check the actual Cargo
graph, runtime/macros/generator and UniFFI gitlink, exact Rust inputs and generated
package hashes. Swift sources, Tuist manifests and orchestration scripts are
separately hashed during the app build. A mismatch records specific input paths
and fails; Tuist `Derived/` files are generated output, not source input.
The shared Apple package is staged at `apps/apple/.build/WeftMedia` from
`apple/WeftMedia` in that same Cargo-resolved Weft source. Its manifest and source
hashes participate in the build guard; no worker/probe path is fixed in the project.

XCFramework slices and app/embedded framework Mach-O platforms must match
`IOSSIMULATOR` or `MACCATALYST`. Linked-library inspection must find
`trove_ffiFFI.framework`. Successful compilation is distinct from actual runtime:
the script never signs, installs or launches and reports `runtime: not run`.
Evidence is `.artifacts/apple/evidence/`; generated artifacts never enter Git.

Catalyst relies on its `generic/platform=macOS,variant=Mac Catalyst` destination
to select the SDK variant. It does not add a global `-sdk macosx` override: that
combination produced inconsistent `Release`/`Release-maccatalyst` SwiftPM object
references during an earlier actual build with the same orchestration. This follows
[Apple's destination guidance](https://developer.apple.com/documentation/xcode/creating-a-multi-platform-binary-framework-bundle),
without copying object files or overriding product directories. The coordinator records actual compilation and runtime separately from these
reproducible build instructions.

## Simulator validation

Select an installed simulator UDID. Boot only if it is not already booted. These
commands are prepared for the coordinator; they are not execution evidence.

```sh
TROVE_SIMULATOR='<installed simulator UDID>'
TROVE_FIXTURE="m04-$(date +%Y%m%d%H%M%S)"
TROVE_APP="$PWD/apps/apple/.build/DerivedData-simulator/Build/Products/Release-iphonesimulator/Trove.app"
xcrun simctl boot "$TROVE_SIMULATOR"
xcrun simctl bootstatus "$TROVE_SIMULATOR" -b
codesign --force --deep --sign - "$TROVE_APP"
xcrun simctl install "$TROVE_SIMULATOR" "$TROVE_APP"
xcrun simctl launch --terminate-running-process "$TROVE_SIMULATOR" studio.everglow.trove -trove-fixture "$TROVE_FIXTURE"
sim-use ui --device "$TROVE_SIMULATOR" --no-raw --json
```

Record source identity and size (`393216 bytes` for the untouched sample). Host
lifecycle should say Source open; Rust phase should say opening, with no invented
capabilities. Use fresh accessibility snapshots and scroll toward later content
with `sim-use gesture scroll-up --device "$TROVE_SIMULATOR" --json`. After a scroll,
read the UI again before tapping. Stable identifiers include `trove.source-identity`,
`trove.source-size`, `trove.lifecycle`, `trove.phase`, `trove.generation`,
`trove.compressed`, `trove.resources`, `trove.in-flight`, `trove.close-result`
and `trove.error`.

```sh
sim-use tap --id trove.read --device "$TROVE_SIMULATOR" --json
sim-use ui --device "$TROVE_SIMULATOR" --no-raw --json
sim-use tap --id trove.release --device "$TROVE_SIMULATOR" --json
sim-use ui --device "$TROVE_SIMULATOR" --no-raw --json
```

Read receipt must show `262144 bytes` and a SHA-256 of actual bytes. While retained,
the compressed reservation is `786432 bytes` (Rust buffer plus conservative host
copy reservation), resources are two and in-flight is zero. After Release Bytes,
Rust compressed/resources/in-flight must all return to zero. Also close directly
with retained bytes to verify automatic disposal. A fast file read may finish
before Cancel Read can be tapped; do not label that as observed cancellation. The
prepared Rust FFI contract tests use a gated source to verify cancellation drain.

Scroll back with `scroll-down` as necessary, refreshing UI each time:

```sh
sim-use tap --id trove.close --device "$TROVE_SIMULATOR" --json
sim-use ui --device "$TROVE_SIMULATOR" --no-raw --json
sim-use tap --id trove.open --device "$TROVE_SIMULATOR" --json
sim-use ui --device "$TROVE_SIMULATOR" --no-raw --json
xcrun simctl launch --terminate-running-process "$TROVE_SIMULATOR" studio.everglow.trove -trove-fixture "$TROVE_FIXTURE"
sim-use ui --device "$TROVE_SIMULATOR" --no-raw --json
sim-use screenshot --device "$TROVE_SIMULATOR" --output .artifacts/apple/simulator-reopened.png --json
```

Close must reach Closed, close result Success and zero budgets. Both reopen paths
must preserve the untouched file's exact local identity and size, and another read
must produce the same count/digest. Exercise background/foreground separately and
repeat after selecting a real file. Import errors stay visible. Use
`xcrun simctl get_app_container "$TROVE_SIMULATOR" studio.everglow.trove data` to
locate the sample for a separately recorded hash; do not modify it while open.

## Catalyst validation

After the independent Catalyst compile:

```sh
TROVE_CATALYST_APP="$PWD/apps/apple/.build/DerivedData-catalyst/Build/Products/Release-maccatalyst/Trove.app"
TROVE_CATALYST_FIXTURE="m04-catalyst-$(date +%Y%m%d%H%M%S)"
codesign --force --deep --sign - "$TROVE_CATALYST_APP"
open -n "$TROVE_CATALYST_APP" --args -trove-fixture "$TROVE_CATALYST_FIXTURE"
```

For computer use, start by selecting the actual launched app by bundle ID
`studio.everglow.trove`, then read the returned accessibility/screenshot state.
Inspect source identity/size, read and release bytes, close/reopen, and use the
app's Quit Trove command. Relaunch with the same fixture and compare source and
read digest. Preserve screenshots and signed artifact identity; signing changes
the compile-time hash. Diagnose and fix installation, signing, Auto Layout, and
runtime failures before repeating validation. Only when computer use itself
cannot operate or continue may Catalyst runtime be recorded as blocked/skipped,
with the concrete cause kept separately from compilation results. Simulator
execution does not establish physical-device performance.

## Library image Preview and Detail

The Library image action captures the live Original with `selectImage(original:)`
before calling `preparePreview()`. A separate Original media-state observer starts
its renderer/lease drain on Closing or Closed, including while the Preview call is
still pending. Waiting for that call before releasing Original would deadlock its
owned close. The Original stream, renderer, buffers and security scope retain the
existing cleanup order.

`LibraryImagePresentation` consumes the actual `TroveLibraryImage.states()` and
uses Rust `setView`, `detail(viewEpoch:)` and `ensureCurrent(viewEpoch:)`. It retains
platform surfaces and live foreign-call observers, with no Swift business epoch,
Ready cache, pending viewport queue, timer or retry. Rust keeps its Library limit
of five media owners and one Host derivation slot. Directory thumbnails are not
part of this path.

UIKit viewport points become physical pixels at the current screen scale, capped
at the existing 4096-pixel per-axis limit. A capped viewport is clipped at its real
point size rather than stretched. Rust placements are divided by that same scale.
Pan deltas are normalized against Rust's whole-image placement, not the cropped
Detail or an assumed view aspect ratio. The existing 1–8 UI zoom range is retained.

Each output PNG is decoded offscreen at its own `outputPixels` dimensions using
the unchanged `AppleImagePipeline` and `ImageIODecoder`. The already oriented PNG
is not cropped or EXIF-transformed a second time using Original geometry. After
decode, `ensureCurrent` immediately precedes visible attachment on the MainActor,
with no suspension in between. The complete Preview is the bottom layer; a real
current Detail output is the upper layer at Rust's source-region placement. The
Detail uses the stage background under its alpha so it replaces, rather than
double-composites, Preview pixels within that region. The
Preview keeps its label while Detail is pending; enlarging it does not create a
Detail result. Source validation hides both layers until Rust permits attachment.
Gesture completion, viewport changes and the Load detail action submit requests
to Rust; Rust alone rejects or replaces obsolete demand.

Close, selection replacement, background and cooperative Catalyst Quit start the
real output renderer/media pumps before awaiting foreign calls. Decoder work must
finish and UIImage references become nil before their input and pixel leases are
released. `ownedCancelAndWait()` is async and throwing: a returned
`LibraryImageCloseReport` is preserved with every cleanup error and both completion
flags. A thrown call without a report remains a separate error, never a fabricated
successful report. Platform cleanup failures are retained separately, and all
remaining owners are still drained. HTTP cleanup acknowledgement does not stand
in for Client local drain or owned Host close.

Local derivation remains `Unsupported` on iOS, including Mac Catalyst. There is no
Local fallback for a Pair request. Positive ROI contracts require the independent
`TROVE_M13_ROI_PAIR_MANIFEST`, supplied by the coordinator after creating a real
Pair and recording actual Host/media derivation output. Required fields are `root`,
`workspaceId`, `mediaFolderId`, `imageItemId`, `imageWidth`, `imageHeight`,
`pairingId`, `storedWidth`, `storedHeight`, `exifOrientation` and
`previewQuadrantRgba`. Dimensions/orientation come from actual image facts;
the four RGBA8 quadrants are premultiplied CPU samples from that exact derived
Preview PNG, not guessed from its source image. Additional provenance fields are
ignored by the UI test. No credentials or fixture data belong in source control.

`LibraryImageContracts` covers DPR/clipping, real Rust epoch and early-error
contracts, Local Unsupported with Original drain, cancellation of a close observer
while a real renderer still owns pixels, and a separate paired product contract.
The paired contract checks Preview CPU pixels, typed source metadata, Detail
dimensions/layer/placement, a stale visible commit after actual decoding, normalized
pan and background close. It does not claim screen painting or an observed remote
operation in flight. Its Preview may reuse the fixture's output: Apple does not
expose the derivation report, so `report=None` and fresh/reuse facts belong to the
coordinator's fixture and Host/media derivation contract evidence. Reuse must still validate
actual source/output headers and typed facts in Rust.

The Local negative and owned-close tests use `TROVE_M12_LIBRARY_MANIFEST`; this does
not relabel the old Local Library media positive as paired ROI evidence. Missing manifests
fail the relevant tests rather than skipping them. New Library waits remain 20
seconds; existing media UI waits remain 15 seconds and its renderer/decode contracts
are unchanged. These are contract sources for centralized execution, not an
implementation-worker build, test or UI result.


## Native libmpv video

The sole video backend is `MPVVideoBackend` with the existing typed Rust source and
read budgets. The native surface is an ANGLE-backed `CAMetalLayer`. The fixed
mpv/FFmpeg/ANGLE closure and its target slices are assembled by the coordinator;
the build does not resolve floating binary versions. The libmpv backend passed its Catalyst
and Simulator minimum loops; the AVPlayer implementation is retired and its
effective contracts migrate to MPV. AVAssetWriter still creates the real H.264
test input, and platform AVFoundation/AudioToolbox/VideoToolbox linkage remains.

`SourceCloseResult` retains the raw media and native backend reports before UI
projection. Media owns errors already accepted through `Closed`; native drain
and delivery of that ACK are separate facts. A rejected ACK or unavailable Rust
report leaves the source owner and security scope retained as incomplete.
Cleanup errors remain typed and ordered, with a sixteen-entry limit and a
saturating omitted count. Repeated observers receive the same owned completion.

`MPVProductContracts` reads `TROVE_MPV_PRODUCT_MANIFEST`, whose `h264` and `high10`
entries each contain a local `path` and an exact `sha256`. Each test opens a real
window with the product model and controls, reads through Rust, changes playback
and seek state, and checks actual typed close reports and released budgets.
Audible sound and visible screen output require separate observations; track
metadata, render submissions, and passing test assertions do not prove them.
`SourceCloseContracts` also checks typed errors, bounded accumulation, and real
Rust backend ACK acceptance. The initial libmpv evidence remains tied to its tested source;
it does not mark the backend retirement and migrated contracts as already run.
The original nine Apple contracts retain real Rust reads, sequence/generation
checks and complete close, with the same 15-second predicates. Weft's former
container-signature contract now uses the real product bridge with deliberately
misleading extensions; central execution must supply the original Matroska input
as `TROVE_MPV_EBML_CONTRACT_FILE`. Missing input fails rather than skips. See
[the exact migration and remaining video scope](VIDEO.md).
