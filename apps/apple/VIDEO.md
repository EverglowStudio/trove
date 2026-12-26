# Apple video with liberika

The generated `TroveFfiApple` package supplies the Rust player, media session
and Metal presenter to the [Apple targets](README.md). Local and Library
panes use `NativeVideoBackend`. It mounts the retained layer on a stable
`VideoSurface`, updates drawable dimensions on display ticks and serializes
audio changes. Online playback shares the Rust presenter across all four
destinations. The TV app uses its own remote-control UI.

Presenter close stops drawing and drains the associated Rust media session.
A returned `MediaCloseResult` acknowledges completion even when cleanup
failed. A thrown close leaves resources retained until the owner can account
for them. The test driver combines the Rust report with typed host cleanup
errors, retaining up to sixteen secondary errors and a saturating omitted count.

## Hosted tests

Use the `TroveVideoContracts` scheme and the `TroveVideoTests` target for
both media and workspace UI tests. Select individual suites with
`-only-testing:TroveVideoTests/<suite>` when using isolated fixtures.
Supply the following environment variables to the test host.

| Variable | Input | Suites |
| --- | --- | --- |
| `TROVE_MEDIA_FIXTURES` | Directory containing e1.mp4 and e2.mp4 | NativePlaybackContracts, NativeVideoContracts |
| `TROVE_MEDIA_TRACKS_FILE` | Original pinned tracks.mkv | NativePlaybackContracts, NativeTrackSelectionContracts |
| `TROVE_MEDIA_PRODUCT_MANIFEST` | JSON with h264 and high10 entries containing path and sha256 | NativeProductContracts |
| `TROVE_MEDIA_LOOPBACK_PORT` | Shared online fixture server port | OnlinePlaybackContracts |

`MediaSourceContracts` checks repository approval and persistence.
`NativePlaybackContracts` covers stale and cancelled reads, seek generations,
track changes, end of playback, corrupt files, misleading extensions and
resource drain. `NativeProductContracts` exercises background and foreground
transitions through the hosted test driver. `GenericVideoActionContracts`,
Library tests and the dual-pane tests use the same presenter.

The dual-pane tests inspect the last mute and volume update acknowledged by
Rust. Verify device output separately. Catalyst `VideoPresentationContracts`
samples the center pixel of the visible UIKit hierarchy after a frame report.
The measured interval includes capture latency. It cannot identify an exact
drawable presentation timestamp. A missing or mismatched capture fails the
pixel check. Set `TROVE_E03_VIDEO_RUNS` to 3 for diagnosis or at least 100
for a timing run. Use the manifest and paired-library inputs documented in
the test for fixed local, paired and shared reads.

## Original samples and actual UI

Use the immutable prepared media corpus
`.artifacts/media-fixtures/m02-synthetic-v1/video/`: `1080p.mp4`, `4k.mp4`,
`long-gop.mp4`, `vfr.mp4` and `tracks.mkv`, checking actual manifest paths before
staging. Preserve manifest SHA-256
`13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7`.
Run the complete matrix against the originals.

Use an isolated test installation. Observe native frames and position before
and after play, pause and seek. Compare Rust rate, track and position with
the input and requested controls. Record digital audio, visible subtitles,
physical speaker output and timing separately.

Close during active playback and rapid seeks, select a different file, reopen,
and exercise real background/foreground and cooperative Catalyst Quit. Record
source identity/version, generation, actual reads/observations, native close/ACK,
Rust close and final compressed/decoded/resources/in-flight zero. Preserve any
SourceChanged or other failed attempt separately from a successful explicit reopen.

NAS/ticket renewal/outage remains outside the local replacement gate. This
architecture alone does not prove seamless renewal, FSKit interoperability,
physical-device power/hardware decode, complete GPU memory or driver-failure
shutdown. Catalyst compilation and actual runtime remain separate results.
