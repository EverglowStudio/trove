# Apple video: libmpv

Apple video uses Weft's `MPVVideoBackend` as its sole playback backend, connected
to the generated `TroveMediaSession` through `TroveVideoBridge`. mpv owns decoding
and A/V timing; Rust owns the pinned source, intent, sequence, generation, budgets,
errors and source close. The public native `stream_cb` API reads opaque tokens,
not local paths or remote URLs. OpenGL render calls use ANGLE Metal and a
`CAMetalLayer`. There is no AVPlayer/resource-loader fallback.

MPV-01 passed the actual Catalyst and Simulator minimum loop with Rust reads,
H.264/High10, visible output, digital application audio, seek and complete close.
The [MPV-01 acceptance](https://github.com/EverglowStudio/weft-workspace/blob/main/docs/implementations/weft-platform/2026-09-20-provider-fskit-library/MPV-01-acceptance.md)
records its exact source and limits, including the unexplained first Catalyst
audio gap. MPV-02's source retirement and migrated contracts require separate
central execution. MPV-03 covers the original video matrix and performance
changes; no historical result is relabeled as a new-backend PASS.

The archived [M06 acceptance](https://github.com/EverglowStudio/weft-workspace/blob/main/docs/implementations/weft-platform/2026-09-20-provider-fskit-library/M06-acceptance.md)
remains the record for the old AVFoundation backend, including Unsupported for
original MKV and the separately derived Apple-compatible track sample. That
historical restriction is not a claim about MPV. The original MP4/MKV bytes remain
the acceptance inputs; no renamed or converted derivative substitutes for them.

`MediaSelectionKind` routes images before backend attachment, leaving their
source-only sessions to ImageSession. Generic data uses the read page. Only the
video route attaches MPV. Extensions select a route, not decoding capability;
actual native container/codec observations produce capabilities. Image failures
do not fall through to video.

A frame observation requires the native rendered-frame count to advance for the
current generation. It is not scan-out, FPS or a physical-display timing sample.
Pixels do not cross UniFFI. Hardware decode, decoder scratch, GPU allocations and
seamless network renewal remain unknown. `videotoolbox-copy` is a request, not
proof of hardware use; software decode such as High10 never implies automatic
transcoding. Each original Rust read is at most 256 KiB. VideoBytes retains the
Rust buffer and host lease through actual last release, including 1/2/14/15-byte
allocations, and checks the lease before and after copying into a native callback.

Background entry closes the native owner and drains its read/render/byte work
before Rust source close and security-scope release. Foreground opens a new paused
session for the same selected URL. It does not resume the old position or provide
background playback. FileProvider ctime changes still yield SourceChanged;
reopening is explicit and never retargets an existing session.

## Central source and build order

First publish Weft with `apple/WeftMedia`, then pin Trove's platform dependencies
and Cargo.lock to the coordinator's full revision. The Apple command explicitly passes `--cargo-feature native-file-bindings`; Web
does not. The generator and shared Swift package both come from the actual Cargo
source. No candidate worktree path is embedded in production orchestration. The fixed
30-XCFramework/header closure must be staged and verified by the native build
entry before consuming the package; AVFoundation/AudioToolbox/VideoToolbox remain
platform links, independently of retiring the old player.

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

`VideoFixture.swift` still uses AVAssetWriter to write a real changing 90-frame,
160×96 H.264 MP4 into an isolated temporary directory. AVFoundation and the
platform audio/video frameworks remain linked. Tests open those bytes through
Rust LocalFileSource and the official generated FFI; no Playing, seek completion,
frame event or Rust read error is fabricated.

`AppleVideoContracts` retains the six original behaviors on MPV:

- actual open/play/frame growth/pause/latest seek/2× rate/natural end/full close;
- rapid successive seeks followed by close with no late state/frame publication;
- real Rust bytes retained across close until actual last release, including
  the original 1/2/14/15/1024-byte cases;
- image/generic source routing excluding video;
- a real native file-version change refusing byte publication and retaining
  SourceChanged through full close;
- corrupt movie rejection without capabilities or frames, retaining its actual
  failure through close and releasing every budget.

The migrated range suite still covers all three original behaviors. Two package
contracts execute MPV's real stream callbacks: a one-byte first read at offset 17
must leave the full 9,000,000-byte pinned end reachable by bounded subsequent
reads, and finite reads clamp only at EOF while invalid seeks/zero-capacity reads
and a UInt64.max-sized source are rejected. MPV capacities are unsigned, so no
signed negative length or AVFoundation all-data-to-end flag exists in this API.

The third range behavior moved to the real product bridge as
`AppleVideoContracts.testContainerObservationUsesBytesNotFilename`: the unchanged
writer's MP4 is renamed to MKV, and the existing original M02 Matroska sample
is copied byte-for-byte under an MP4 name. The test requires native container
capabilities, never a local signature-parser answer. Central execution
must provide `TROVE_MPV_EBML_CONTRACT_FILE` pointing to the pinned original
`tracks.mkv`; an absent input fails, not skips. MPV's native Matroska and libavformat
symbolic names identify the same container; unknown, MP4 or extension-only answers
fail. The corrupt-movie test preserves the unknown-byte rejection. This relocation
leaves 12 migrated contracts: two range, seven product and three interleaving.

`AppleVideoInterleavingContracts` holds the existing request pump after real Rust
commands. One actual PLAYBACK_RESTART seek completion under S is reported after
Rust accepts S+1 in the same generation. It must be rejected as Stale, then the
same completed position must be accepted for S+1 with exit from Seeking. Two more
contracts hold actual Rust read waiters during opening, advance generation for
seek or track selection, and return actual Stale/Cancelled before new delivery.
They still require healthy recovery, seek/track/play and an error-free full close.

MPV generation changes intentionally retire old cookies and reload the same pinned
source. The former identical AVPlayer/item/asset assertions are replaced by the
same Rust session/source and MPV backend/layer identities, plus actual reads and
frames from the new generation. Native failures must remain empty in these healthy
interleavings; the backend independently retains any real END_FILE ERROR, so an
unexpected error is a failure to resolve, not an allowed suppression. No deadline
or seek precision is relaxed: predicates remain 15 seconds with 10 ms polling,
seek error remains below 100 ms, and post-close stability remains 150 ms.

Both product harnesses require actual backend drain, successful ACK, no native
cleanup error/overflow, full typed Rust close and zero resources, in-flight work,
compressed and decoded bytes. A missing ACK does not permit awaiting Rust source
close behind the rejected backend release. Native close and Rust source close are
separate owned results.

After central generation and build, execute the dedicated UI-hosted test scheme
on Simulator and Catalyst. For Simulator, retain the existing process allowance:

```sh
export TROVE_SIMULATOR='<installed simulator UDID>'
export TROVE_MPV_EBML_CONTRACT_FILE='<pinned original M02 tracks.mkv>'
xcodebuild -workspace apps/apple/Trove.xcworkspace -scheme TroveVideoContracts \
  -configuration Debug -destination "platform=iOS Simulator,id=$TROVE_SIMULATOR" \
  -derivedDataPath apps/apple/.build/DerivedData-video-tests -jobs 2 \
  -parallel-testing-enabled NO -maximum-concurrent-test-simulator-destinations 1 \
  -test-timeouts-enabled YES -default-test-execution-time-allowance 60 \
  CODE_SIGNING_ALLOWED=NO CODE_SIGNING_REQUIRED=NO test
```

The coordinator must forward the fixture environment to the actual XCTest runner
and use a path readable in that target's environment. The product target includes
the existing native MPV suites and RangeContracts. Select RangeContracts
explicitly when checking the byte-range boundary. Use existing MPVProductContracts H.264/High10 manifest inputs without
changing its contract. Record actual source/dependency hashes, inputs, commands,
versions and xcresult. Compilation, skipped fixture tests and source inspection
do not establish passing runtime or close evidence.

## Original samples and actual UI

Use the immutable workspace corpus
`.artifacts/media-fixtures/m02-synthetic-v1/video/`: `1080p.mp4`, `4k.mp4`,
`long-gop.mp4`, `vfr.mp4` and `tracks.mkv`, checking actual manifest paths before
staging. Preserve manifest SHA-256
`13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7`.
MPV-03 evaluates these originals without substituting the old converted track
fixture or assuming support from a filename.

Install and launch the separately signed App using [the host commands](README.md).
Choose the staged input through the actual system picker. Observe native frames
and position before and after play, pause and seek; a button tap or increasing
counter alone is not visible playback. Controls retain `trove.video-play`,
`trove.video-pause`, `trove.video-seek-seconds`, `trove.video-seek`,
`trove.video-rate`, `trove.video-audio` and `trove.video-subtitle`. Compare observed
Rust rate/track/position with the input's actual facts and requested control.
Digital audio, visible subtitle, physical speaker output and timing measurements
have different evidence scopes.

Close during active playback and rapid seeks, select a different file, reopen,
and exercise real background/foreground and cooperative Catalyst Quit. Record
source identity/version, generation, actual reads/observations, native close/ACK,
Rust close and final compressed/decoded/resources/in-flight zero. Preserve any
SourceChanged or other failed attempt separately from a successful explicit reopen.

NAS/ticket renewal/outage remains outside the local replacement gate. This
architecture alone does not prove seamless renewal, FSKit interoperability,
physical-device power/hardware decode, complete GPU memory or driver-failure
shutdown. Catalyst compilation and actual runtime remain separate results.
