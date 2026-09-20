# Trove Apple media host

This SwiftUI host consumes the actual shared `trove-ffi` media session. Tuist
declares iPhone, iPad and Mac Catalyst destinations in one project. The page opens
a versioned native file, shows its Rust identity/size/state/budget, reads at most
256 KiB, explicitly releases bytes, and closes/reopens the source. The default
sample is 384 KiB and contains Unicode text; Choose File opens an actual selected
file under a retained security scope. A filesystem path is never a CAS hash.

Generic sources remain source-only and show Rust `Opening`. Images are routed
before backend attachment for M08's exclusive ImageSession ownership. The M06
video adapter attaches Weft's AVFoundation backend and shows a native layer,
play/pause/seek/rate and track controls. Only actual backend observations advance
Rust playback state. See [video contracts, executed scope and central commands](VIDEO.md).
Format support follows the actual source and backend; hardware decode is not measured.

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
M06-containing Weft revision and updates the lockfile. All platform dependencies
must use that one full revision. No build/install/test was executed by the M06
implementation worker.

```sh
export CARGO_TARGET_DIR='<coordinator-assigned shared Cargo target>'
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
cargo test --locked -p trove-ffi -j 2
python3 tools/apple.py --offline sources
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

Only the coordinator runs these commands, serialized with other heavy work.
`bindings` builds the actual Weft `tools/weft-bindgen`, then invokes `artifacts
build --target apple --cargo-feature native-file-bindings --managed-layout` for `aarch64-apple-ios-sim` and
`aarch64-apple-ios-macabi`. Optional `bindings --device-slice` adds physical iOS.
Offline mode uses only cached dependencies; it never installs a missing target.
The generator is not copied or replaced by a prebuilt probe. M05 Web generation
imports the same `tools/apple_sources.py` resolver.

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
references during S01's actual build with the same orchestration. This follows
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
