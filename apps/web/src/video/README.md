# M07 Web video backend

The coordinator completed the scoped M07 browser acceptance on 2026-09-20,
including actual Chrome and Safari production MKV EOF/replay/close. The final
published Weft source is `e96120c25ba3d074054125420251f6c73ae14b93`; its checked
binding receipt SHA256 is
`323bf53753d7a0233a68044688246c7daef7165fff01010486ecc676bd27810d`.
The final Trove publication commit is recorded in the workspace acceptance document.
The worker prepared source and documentation without running builds, typecheck,
tests, installation, generators, commit or push. The original M05 18 browser
assertions and their timeouts are unchanged.

## Central results and source boundaries

Evidence paths below are relative to the workspace `.artifacts/trove-m07/`.
They combine valid scoped runs; they are not a claim that every contract was
rerun against the final revision. Full scope, source receipts, the sole R1 and
backlog are recorded in workspace
`docs/implementations/weft-platform/2026-09-20-provider-fskit-library/M07-acceptance.md`.

| Actual coverage | Weft source | Result / evidence |
| --- | --- | --- |
| Original M05 host regression | `3433a170` | 18 passed in `browser-short-01/browser-report.json`; that diagnostic run then failed the first R1 case and left 20 cases unexecuted |
| Native frames, exact PTS seek, rates, MSE audio, WebVTT, fixed renewal, large source, typed errors and budgets | `35adb540` | 13/13, browser duration 26.389 s, `browser-video-02/browser-report.json` |
| R1-01 body cancellation/Io/Integrity and R1-02 pre-allocation admission | `35adb540` | First five cases passed in `central-04/browser-report.json`; the later remove-observer failure did not make that entire run pass |
| R1-03 native remove windows | `35adb540` | 3/3, command 14.747 s, `browser-remove-06/`; real completion/dispose timeline, no early lease loss or remove abort |
| Real pause and renewal | `35adb540` | 1/1, paused 301,207 ms, command 312.542 s, `browser-long-01/`; actual 401 → POST 200 → 206 and a presented renewed GOP |
| EOF and removal regression | `8d30d715` | EOF 2/2 (command 28.231 s), remove 3/3 (10.744 s), `browser-eof-01/`; formal receipt check, typecheck, contract and production builds also passed |
| Production Chrome and Safari | `8d30d715` | Real native file picker, MKV Finished, visible seek, replay to Finished, Closed / All clear; `cua-eof-01/observations.json` |

The `35adb540` runs used receipt
`85ed82bf7a07cb696bd88a471165f22d0ca57e00c05c6094cc33aa79566aa88f`.
The original `3433a170` receipt was
`7e4a9a82cf95b852706e5f2b6882869c220d3235fd0969805ac84f916185b5fc`.
Failures and static candidate history remain archived. In particular, central-03
ran unchanged old sources after a failed copy guard; its binding PID had already
exited when inspected, no signal was sent, and it is not new-candidate evidence.

The old production Chrome/Safari run reached frame 95 / PTS 3.958 but remained
Buffering. Native range eviction reopened an ended MediaSource; the cached final
range then returned without restoring EOS. The published repair restores EOS
after real removal drains, checks generation/close/buffer state, and avoids
appending the terminal GOP again. EOF is still reported by the real media element.
The two new contracts cover File MKV and HTTP MP4, trusted native ended plus Rust
Ended, final compositor PTS, same-session/element/URL seek to 1 s and replay, two
GOP appends per pass, and actual resource close. Their `native-eof.json` attachments
show zero final Rust budget/resources, no live object URL or SourceBuffer, and no
page error; decoder/GPU memory remains unknown.

Production CUA separately used installed Chrome and Safari 27.0
(22625.1.29.11.27). Both reached visible Finished at MKV frame 95 / PTS 3.958,
then replayed after an actual slider seek (Chrome Home to 0 s; Safari click to
visible 2 s), and closed. Safari's earlier setValue-to-1 attempt had no verified
effect and is not counted. Screenshots belong to the coordinator's actual CUA
calls. This is not Safari remote renewal, the full Chrome format/rate matrix,
audio-quality, synchronization or process-memory evidence.

## Public consumption and ownership

`WebMediaHost.open(input, id, mount)` is unchanged. `SourceInput` now also accepts:

```ts
{
  videoChannel: {
    name: string,
    size: number,
    sourceId: string,
    channelId: string,
    version: string,  // strong quoted ETag
    path: string,
    renewPath: string,
  },
  videoSubtitles?: readonly { file: File, label: string, language: string }[],
}
```

The same optional `videoSubtitles` is accepted alongside `file`. Files are retained
immutable snapshots. Channel objects and the subtitle list are copied at creation.
The existing `remote` branch keeps its original 8 MiB preview policy; large video
channels use bounded Rust reads and MSE, never the old whole-source Blob path.
These are backend inputs for the M11 product controls; this change does not add a
channel/track settings UI to the shared MediaPage.

`createVideoChannel(api, input)` returns `PlatformSource` with
`bindSession?(session: TroveMediaSession): void`. Host open calls this immediately
after `TroveMediaSession.openSource(source.callback)`. It attaches no backend.
M08 can still call `isImageSource` at this point, before constructing HtmlSurface
or calling attachBackend. ImageSession owns a separate close/drain branch and
must not enter video's Closed fallback. This seam was coordinated with M08.

`HtmlSurface.closeSurface(): Promise<SurfaceDisposal>` retains the local
`{ result: MediaCloseResult, drained: boolean }` receipt after video drain;
`disposeSurface(): void` only immediately disconnects/stops the platform surface.
`closeBackend` sends `{ tag: "Closed", result }` only after that drain and retains
the separate ACK error. The final ACK bypasses ordinary stale-event filtering.
The host keeps its owner when drain or ACK is incomplete and does not wait on a
Rust close whose backend has not acknowledged. A failed backend pump still
reports Worker through this same boundary, retaining the raw stream error.
The disposal promise keeps the first error, at most 16 subsequent cleanup
errors, and a saturating omitted count. It continues each local cleanup step.
An error already accepted through Failed is not copied from a Rust snapshot;
MSE's re-observation of that exact retained failure is not a new cleanup error.
The media error stays in Rust's final report. These local receipts do not recover
errors already collapsed inside the existing Weft MSE/input scalar close APIs,
and do not establish total browser/GPU drain or a new Web playback backend.
MPV-01 changes here are source-only until the central regenerated-WASM checks.

`VideoSurface` delegates to the Weft platform adapter and executes full requests
from Rust. No business state, command queue, codec decoder or playback clock is
implemented in JS. The JS generation marker only scopes actual platform work.
Play/pause/rate come from native events; presented counts come from real frame
callbacks. Native video retains one element and one File URL across seeks.
MSE retains one element, MediaSource, SourceBuffer and URL across requests.

## Stable authenticated channel protocol

- `path` and `renewPath` must be same-origin absolute paths without URL credentials,
  query or fragment. Fetch uses same-origin credentials, no-store, redirect:error.
  Authentication/authorization belongs to the existing logged-in server session.
- GET includes exact Range and If-Match. A 206 must carry the same ETag, exact
  Content-Range/size, Content-Length and unencoded bytes. Every callback is at most
  256 KiB. 412 is SourceChanged and never starts renewal.
- A 401 on a read invokes one coalesced `session.renewSource()`; this calls the
  actual generated Rust-to-host `renew` callback. The read retries once. Repeated
  401 fails. This stage's controlled server uses 401 specifically for expiration.
- Renewal POST includes If-Match and returns application/json, with an exact
  Content-Length of 2..4096 bytes and `{sourceId, channelId, version, size}`.
  All four fields must match the original descriptor. Changed fields fail with
  SourceChanged. Returned URLs or mutable identity are never adopted.
- Source cancellation aborts fetch and drains response readers. Callback cancellation
  observers and leases are explicitly disposed. Renewal's tiny JSON/FFI overhead
  is bounded at 4 KiB but not an exact JS heap measurement.
- Renewal reads the complete body before its UTF-8/JSON validation catch. A native
  body DOMException AbortError with an aborted network signal becomes Cancelled
  even when the browser creates a different object from `signal.reason`. This
  normalization is limited to the real body reader, after cancel/unlock drain;
  its first read/content failure takes priority over a repeated cancel rejection.
  Network failure remains Io; only malformed bytes/JSON become Integrity. A
  cancelled token cannot erase a typed identity/content error or unrelated I/O.
- No renewal assigns src, reconstructs a session or seeks to conceal a reset.
  Rust counts transport renewal separately. SeamlessRenewal stays Pending until
  the compositor presents a frame inside a GOP appended after a real renewal.

The server contract is implemented by the dedicated loopback e2e fixture. It is
not a claim that NAS/CDN/provider authorization or a production renewing endpoint
already exists. Expiry uses real HTTP responses, not an intercepted mock fetch.
The contract-mode video proxy forwards an actual upstream error or incomplete
close by destroying its downstream response. This is necessary fixture wiring:
Node's `pipe()` alone leaves the browser response open after an upstream failure.
Without that propagation, a pending body read has not delivered an I/O error to
Rust, and remaining in Seeking is not evidence of a Rust state/generation bug.
The M05 proxy and product surface/FFI remain unchanged.

## Build sources and central commands

Publish/integrate the Weft source first, update Trove's fixed Weft dependencies and
lockfile centrally, then regenerate bindings through the established entry point.
`video/build-source.ts` first runs the existing read-only binding check, then reads
`sources.platform.root` from the verified receipt. The alias must contain the real
Weft `crates/weft-media/web/video/index.ts`. An old pin fails explicitly. No
worktree override, copied platform implementation or handwritten d.ts is used.
Mediabunny is resolved from Trove's installed graph and must be exactly 1.58.1.

Vite and the central typecheck script share that resolver. Typecheck writes only
`apps/web/.artifacts/video-tsconfig.json`, extends the original config (including its
strictness and e2e include set), and adds paths to the real implementation/types.
It neither generates bindings nor modifies dependency locks. Central installation
updates the Bun lock once; the worker has deliberately left it unchanged.

From the integrated Trove root, after source publication/pinning:

```sh
# Rebuild formal bindings when the pinned source changes; use the central cache.
python3 tools/web-bindings.py build --target-dir $WORKSPACE/weft-demo/target
python3 tools/web-bindings.py --offline check
bun run web:typecheck
bun run --cwd apps/web build:contract
TROVE_MEDIA_CORPUS=$WORKSPACE/.artifacts/media-fixtures/m02-synthetic-v1 bun run --cwd apps/web test:browser e2e/error-fields.spec.ts e2e/media.spec.ts e2e/source-errors.spec.ts e2e/switching.spec.ts e2e/video.spec.ts e2e/video-review.spec.ts
TROVE_MEDIA_CORPUS=$WORKSPACE/.artifacts/media-fixtures/m02-synthetic-v1 bun run --cwd apps/web test:browser e2e/video-renewal-long.spec.ts
TROVE_MEDIA_CORPUS=$WORKSPACE/.artifacts/media-fixtures/m02-synthetic-v1 bun run --cwd apps/web test:browser e2e/video-eof.spec.ts
bun run --cwd apps/web build
```

These are reproduction commands, not an instruction to rerun unaffected accepted
contracts. The corpus path above is the assigned local fixture; it is an environment input,
not hardcoded in the tools. Preserve each run's `.artifacts/web/browser-report.json`,
traces and attachments separately before the next run. Do not run the short suite
and long-pause suite or other heavy work concurrently. The long test uses real
elapsed time over 300 seconds and has its own 380-second timeout.

The original Playwright project runs installed Chrome. It does not run Safari.
For Safari use the production page and the same host entry/fixture protocol under
the coordinator's Safari/CUA harness; record actual version, codec/MSE/rVFC support,
frame PTS, track/clock behavior, channel requests and physical close. Playwright
WebKit must not be recorded as Safari. Do not broaden build or testing by changing
the original 18 assertions or timeout.

## Verified coverage and limits

- Four actual M02 originals: native 1080p, 4K, long-GOP and VFR playback; frame
  count growth, exact M02 PTS seek and unchanged media object/URL.
- 1x/2x/4x native clock observation and frame growth.
- Actual tracks.mkv audio packets remuxed to MSE; decoded audio output is measured
  with an AudioContext analyser against the fixture's 440/660 Hz tracks. The
  analyser is a test observer and is explicitly closed. Embedded SRT is
  **Unsupported** and absent from selectable tracks. This is partial audio/video
  evidence, not complete support for that MKV sample; M10/M12 remains a dependency.
- Fixed WebVTT File sidecar, actual TextTrack active cues after two exact seeks,
  subtitle screenshots, disable and close. The test fixture deterministically
  converts M02's hashed SRT to WebVTT; the product does not claim an SRT converter.
- Real 401/POST/206 renewal and post-renewed-GOP frame, unchanged source/generation,
  URL and session; the separate long test pauses over 300 real seconds.
- Changed renewal and wrong Content-Range remain typed close failures. Actual
  blocked renewal is cancelled/disconnected and all pending I/O is drained.
- A deliberately retained Rust lease causes Busy and keeps close pending until
  explicit disposal; opaque decoder/GPU memory is still unknown.
- A real HTTP source over 8 MiB adds one valid 16 MiB `free` box to the hashed M02
  1080p MP4. Its distinct resulting hash and ranges are recorded. It tests lazy
  source-size handling, not a long-duration/high-throughput result.
- Tests wrap actual URL creation/revocation and inspect actual MediaSources,
  SourceBuffers and detached HTMLVideoElement. This is resource lifecycle evidence,
  not process RSS/GPU reclamation timing or an absence-of-leaks proof.

No decoder/GPU heap bound, hardware decoding guarantee, 8K/high-bit-depth/B-frame
matrix, professional subtitle rendering or production server integration is
claimed. Safari evidence is limited to the production MKV sequence above. The
sole R1 found no P0, three P1 issues and one P2 backlog item. The coordinator
selected all three P1 repairs and verified their eight focused contracts across
the recorded runs; no second review was started.

A browser without requestVideoFrameCallback is explicitly Unsupported by this
backend: it cannot provide M07's presentation/precise-seek evidence. Negative
timestamp/codec priming and reliable audio/video drift measurement are not covered
by the tone-selection observer. The tests establish decoded track choice, not a
general synchronization performance claim.

## Selected R1 repairs and contracts

`e2e/video-review.spec.ts` adds eight focused real-browser contracts, without
changing the original 18 M05 assertions or any existing timeout:

- R1-01: renewal returns 200 headers plus one byte and hangs in a real body read.
  Closing must disconnect HTTP, drain the reader and close without Integrity.
  A separately released socket interruption must retain Io; actual invalid UTF-8
  and invalid JSON bodies must retain Integrity, including after close. The
  reader observer calls the real fetch/getReader/read/cancel and preserves thrown
  values. It records operation, native DOMException type, signal state and reason
  identity. All four renewal-body cases save diagnostics in `finally`, including
  when a state/error/close assertion fails. The actual owning session's renewal
  calls and terminal backend reports are observed with their real errors and
  Rust state/generation/sequence, in a 64-event log with an explicit drop count;
  no return value, exception or backend report is fabricated.
- R1-02: the hashed M02 1080p MP4 retains media offsets by replacing its original
  `moov` with an equal-size `free` box. Its original movie children move to a tail
  `moov` with an extended-size header and a valid 64 MiB `free` child. The real
  range path must reach that header, return Busy before its payload, and never
  request a numeric Uint8Array/ArrayBuffer allocation over 1 MiB. The observer
  calls the actual constructors; it neither rejects nor changes allocation.
  This is a JS byte-allocation observation, not total browser/native/Wasm/GPU
  memory. The old large top-level `free` sample remains a separate lazy-read case.
- R1-03: clear/evict invoke real `SourceBuffer.remove`, then issue a replacement
  seek or close inside that call while native `updating` is true. The observer
  installs completion listeners before `addSourceBuffer` returns to production;
  a capture listener registered inside `remove` does not guarantee that ordering
  on Chromium's non-Node EventTarget. The original late listener remains diagnostic.
  Each sample synchronously reads resident fragment bytes and the actual Rust
  `session.snapshot()` budget. The independently consumed HostView budget is
  recorded separately and does not decide whether the lease was lost.
  A 64-entry timeline (with a dropped count) records stage/time, native event type,
  trust and event phase, Rust phase/generation/sequence/charge, resident bytes,
  attachment/updating and the completion boundary. Old-generation generated
  `TroveMediaLease.dispose()` calls are observed before/after the original method;
  each entry records a local object ID and its real `reservedBytes()`/`generation()`.
  This observes explicit disposal and Rust accounting, not native decoder memory
  or garbage collection. No completion event is held back, synthesized or
  redispatched, and no disposal is replaced or deferred. All three modes save
  `native-remove-drain.json` in `finally`, including assertion failures. Central
  `browser-remove-06/timeline-summary.json` established the real completion →
  dispose-return accounting boundary; all three modes had lost=false, aborts=0
  and no early append. The unchanged assertions also passed after the EOF repair
  in `browser-eof-01/remove-browser-report.json`. Static event-order analysis
  alone was not treated as runtime evidence. Original assertions, timeouts and
  object/URL close checks remain.

The Weft public size gate now admits index/cluster bounds before Mediabunny can
allocate a parser slice. Rust read/FFI limits, the 32 MiB total compressed cap and
native File route remain. Matroska's real 1.3 MiB M02 clusters use the mature
streaming CustomSource form and a prior `6 * largestClusterBytes` reservation;
each cluster is capped at 2 MiB, metadata at 1 MiB, and multiple segments or
unknown-size clusters are refused. Large ISO media payloads still use sparse
header/range reads. See the actual Weft adapter README for the full admission and
retention budget; parser object/GPU/decoder heap remains unknown.

R1-B01's repeated-target seek oracle remains P2 backlog: it does not bind the
cached lastSeek value to the newly requested generation/sequence. Existing rate
tests cannot by themselves prove completion of every repeated target. This work
does not change that helper or claim fresh evidence for a repeated target; the
new EOF replay uses a first seek to 1 s. The JSON attachments, constructor
observations, real HTTP rows and native MSE events remain archived with their
actual source revisions.
