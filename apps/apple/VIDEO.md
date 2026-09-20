# M06 Apple video

This adapter connects the shared `WeftMediaApple` package to the existing
generated `TroveMediaSession`. No FFI signature or Rust media state machine is
changed. Central validation on 2026-09-20 passed three shared range contracts and
nine real AVFoundation contracts, plus iOS 27 Simulator and macOS 27 Catalyst
builds and actual UI execution. The simulator exercised the five M02 video inputs;
Catalyst exercised 4K, original MKV and a separately recorded Apple-compatible
multi-track derivative. Original MKV returned Unsupported on both. The derivative
copied video/audio and converted subtitles; it does not establish original MKV
support or integration with the production M10 pipeline. The complete source,
binary, input and evidence matrix is recorded in the workspace
[M06 acceptance](https://github.com/EverglowStudio/weft-workspace/blob/main/docs/implementations/weft-platform/2026-09-20-provider-fskit-library/M06-acceptance.md).

`MediaSelectionKind` routes images before `attachBackend`; M08's ImageSession must
own those source-only sessions exclusively. Ordinary data uses the M04 read page.
Only the video route attaches the AVFoundation backend. File extensions select a
route, not support; actual byte signatures and AVFoundation metadata produce
capabilities. `.mkv` is attempted honestly rather than renamed or declared playable.
M08 confirmed this boundary. Image probe/load failure must never fall through to
video. Its separately owned image route patch is integrated only after the new
image bindings are generated; this candidate intentionally imports no image types.

The product maps full Rust requests and actual platform reports. A sampled decoded
frame is counted only when a new native output buffer exists and AVPlayerLayer is
ready; actual on-screen output still requires observation. Pixels never cross
UniFFI. Hardware decode, decoder scratch, GPU allocations and seamless renewal stay
unknown. The shared byte channel reserves copies before allocation, reads at most
256 KiB and retains native NSData/Rust leases through actual last release. The
1/2/14/15-byte contracts cover Swift Data's inline-storage boundary.

Background entry uses M04's finite cleanup task: the native player, loading work
and supplied bytes are released before Rust closes. Foreground opens a new paused
session for the same selected URL; it does not claim background playback or resume
the prior position. FileProvider's genuine ctime changes still yield SourceChanged.
Reopening is explicit; no existing session silently changes its version.

## Central source and build order

First publish Weft with `apple/WeftMedia`, then pin Trove's platform dependencies
and Cargo.lock to the coordinator's full revision. Integrate the coordinator's
`native-file-bindings` feature/public-module change in `trove-ffi` before generating.
The Apple command explicitly passes `--cargo-feature native-file-bindings`; Web
does not. The generator and shared Swift package both come from the actual Cargo
source. Neither M06 worktree path is embedded in production orchestration.

Run these sequentially from the integrated Trove root, with centrally assigned
shared caches and an already installed simulator. Do not run beside another build.

```sh
export CARGO_TARGET_DIR='<coordinator-assigned shared Cargo target>'
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
python3 tools/apple.py --offline sources
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

`build` stages `.build/WeftMedia` from the Cargo-resolved source and verifies its
manifest/source hashes along with generated bindings and product source. SwiftPM
cache output is excluded. Catalyst uses destination-only SDK selection; do not
restore `-sdk macosx` or copy object files between configuration directories.

## Real executable contracts

The `TroveVideoTests` target writes a small changing H.264 MP4 into an isolated
temporary directory during its test run, then opens it through real Rust
LocalFileSource and the official generated FFI. It does not fabricate Playing or
Presented events. Tests cover:

- AVFoundation open, time/frame availability growth, pause, latest seek, 2× rate,
  real end notification and complete release;
- successive seeks followed by close, with no later state/frame publication;
- native data retained across close, including short allocations, before actual
  release returns Rust resources and bytes to zero;
- image/source routing that excludes video attachment;
- changed native file version refusing byte publication and retaining its error;
- corrupt movie rejection without playback, followed by resource cleanup.

`AppleVideoInterleavingContracts` adds three contracts for the two M06 R1 fixes.
It holds the existing request pump after real Rust commands, without changing the
FFI, adapter API or production scheduling. A real completed seek is first reported
under S after Rust accepts S+1 in the same generation; the contract requires a
Stale rejection followed by an accepted completion for S+1 and exit from Seeking.
Two loader contracts hold an actual native read's FFI waiter, let Rust advance the
generation for seek or track selection, and return real Stale/Cancelled before
delivering the new request. Both must keep the native item healthy, continue
seek/track/play using the identical player/item/asset, and close with zero retained
resources and no close error. The existing six contracts and 15-second predicate
deadline are unchanged. These new contracts are prepared, not yet executed.

After the simulator project build, run the dedicated test scheme centrally:

```sh
export TROVE_SIMULATOR='<installed simulator UDID>'
xcodebuild -workspace apps/apple/Trove.xcworkspace -scheme TroveVideoContracts \
  -configuration Debug -destination "platform=iOS Simulator,id=$TROVE_SIMULATOR" \
  -derivedDataPath apps/apple/.build/DerivedData-video-tests -jobs 2 \
  -parallel-testing-enabled NO -maximum-concurrent-test-simulator-destinations 1 \
  -test-timeouts-enabled YES -default-test-execution-time-allowance 60 \
  CODE_SIGNING_ALLOWED=NO CODE_SIGNING_REQUIRED=NO test
```

For the focused R1 run, add
`-only-testing:TroveVideoTests/AppleVideoInterleavingContracts` to the same command.
Keep the full original scheme run for the existing real I/O, SourceChanged and
close-error contracts; do not replace it with the focused run or increase its
timeouts to accept a failure.

Record the command, tool versions, source hashes and xcresult. A test failure or
timeout is not a passed close contract. The shared package has three separate
RangeContracts; its README contains the central command. Tests using a native
output/layer establish decoder observations, not physical display latency or FPS.

## Original M02 samples and actual UI

Use the workspace's immutable corpus
`.artifacts/media-fixtures/m02-synthetic-v1/video/`: `1080p.mp4`, `4k.mp4`,
`long-gop.mp4`, `vfr.mp4` and `tracks.mkv` (confirm actual manifest paths before
staging). Keep original manifest SHA-256
`13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7`
with results. Copy selected fixtures only into the coordinator's isolated simulator
FileProvider directory, then select them through the real system picker. No test
helper calls MediaModel.select internally.

Install/launch the separately signed simulator App using [the host commands](README.md#simulator-validation).
For video, use fresh snapshots and these stable controls; wait for scroll
deceleration before tapping so a tap does not merely stop scrolling:

```sh
sim-use ui --device "$TROVE_SIMULATOR" --no-raw --json
sim-use tap --id trove.choose --device "$TROVE_SIMULATOR" --json
# Select the staged sample in the actual system picker, then take a fresh snapshot.
sim-use tap --id trove.video-play --device "$TROVE_SIMULATOR" --json
sim-use ui --device "$TROVE_SIMULATOR" --no-raw --json
sim-use tap --id trove.video-pause --device "$TROVE_SIMULATOR" --json
sim-use tap --id trove.video-seek-seconds --device "$TROVE_SIMULATOR" --json
sim-use paste '1.500' --replace --device "$TROVE_SIMULATOR" --json
sim-use tap --id trove.video-seek --device "$TROVE_SIMULATOR" --json
sim-use screenshot --device "$TROVE_SIMULATOR" --output .artifacts/apple/video-seek.png --json
```

Compare observed position with the requested time and that fixture's PTS, and
visually inspect the native surface. Observe changing frames/time in separate
snapshots; a button tap, timer callback or growing counter alone is not visible
playback. Rate/track controls are `trove.video-rate`, `trove.video-audio`,
`trove.video-subtitle`. Read observed Rust track IDs/rate as well as selecting a
desired control, and verify the audible language/visible subtitle where available.
The replace/paste command uses the simulator's connected hardware keyboard. For
a soft-keyboard-only session use sim-use's edit-menu paste with
`--via-menu --target-id trove.video-seek-seconds`, selecting existing text in the
actual UI first. Do not count an unchanged draft or receipt as a completed seek.

Close during active playback and rapid seeks, switch to a different file, reopen,
and exercise actual Safari background/foreground. Record process identity, selected
source/version, fresh capabilities, actual reads/observations and final
compressed/decoded/resources/in-flight zero. Preserve any SourceChanged failure
separately from a successful explicit reopen.

The original multi-track input is Matroska with H.264, two AAC tracks and SubRip.
Record AVFoundation's actual result first. If unsupported, preserve that matrix
entry. A **separate derived test input** can isolate Apple-compatible audio and
subtitle controls without claiming original MKV support. For the coordinator only:

```sh
mkdir -p .artifacts/apple/m06-derived
ffmpeg -nostdin -n -threads 2 \
  -i "$WEFT_WORKSPACE/.artifacts/media-fixtures/m02-synthetic-v1/video/tracks.mkv" \
  -map 0:v:0 -map 0:a -map 0:s:0 -c:v copy -c:a copy -c:s mov_text \
  -movflags +faststart .artifacts/apple/m06-derived/tracks.mp4
```

Record original/output hashes, exact tool version and command. Video/audio are
copied; subtitles are converted, so this is not a claim of wholly lossless remux.
Production derived representations belong to M10. No broad-format backend is
added without actual sample evidence.

## Remaining integration boundaries

Real NAS/ticket renewal/outage needs P14/M12. The loader keeps one asset/channel;
it never changes src to conceal expiration, but that architecture alone does not
prove seamless renewal. M08 owns image decode/display and its FFI additions.
The M04 default source-copy/Quit P2 backlog is unchanged by this video work.

Catalyst compilation and local installation/runtime are separate results. Use the
host's Catalyst instructions and computer use on `studio.everglow.trove` for native
surface, controls and Quit cleanup. Only a concrete inability to continue computer
use permits recording runtime as blocked/skipped under the user's exception.
Build, launch, Auto Layout and product failures require diagnosis, fixes and actual
reverification. Simulator playback does not establish Catalyst runtime, real-device
power/hardware decoding or FSKit interoperability.
