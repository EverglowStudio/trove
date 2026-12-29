# Trove Web media host

This React/Bun/Vite/Tailwind application consumes the real `trove-ffi` WASM
bindings shared with Apple. `packages/media-ui` is the presentation layer.
The browser owns file selection, ephemeral navigation, input drafts, native HTML
surfaces and platform I/O. `TroveMediaSession` owns playback intent, observed
state, request sequence, generation, cancellation, admission and close. There is
no TypeScript business RPC, mock media runtime or handwritten binding declaration.

The host awaits `initialize()` from the generated browser `platform.js` through the
Web-owned binding adapter (`src/bindings.ts`) before using the `trove_ffi` namespace
in `target/bindings/wasm/src/ffi/browser/index.js`. `@trove/media-ui/bindings` no
longer performs eager top-level WASM initialization; `src/bindings.ts` registers static
Vite-discoverable imports via `setMediaBindings(...)` and exposes host-controlled
`initWebBindings()`, `getWebBindings()`, and `closeWebBindings()`. `src/style.css`
owns `@source "./";` and imports `@trove/components/style.css`, `@trove/panels/style.css`,
and `@trove/media-ui/style.css`.
The binding build checks the live WASM plan before compilation and compares the
published host manifest, lockfile, target dependency graph and artifact hashes
against the receipt. Missing or stale artifacts fail the build. The generator
comes from the Weft checkout selected by Cargo, through the shared
`tools/apple_sources.py`; no sibling worktree or separately cloned fork is used.

## Dedicated Web Worker, OPFS vs HTTPS Capabilities, and Shared Panels

`apps/web` exposes a top-level surface switcher preserving the default Media Stage
(`/`, `#/media`) used by Playwright media/library contracts alongside the unified
**Library & Rating Workspace** (`#/workspace`, `src/workspace/WebWorkspaceView.tsx`)
built from `@trove/components` and `@trove/panels` (`RatingWorkspacePanel`,
`ViewBrowserPanel`, `InspectorPanel`, `ActionBarPanel`, `ViewEditorPanel`,
`JobsActivityPanel`).

- **Dedicated Web Worker (`src/worker/trove.worker.ts`, `src/worker/runtime.ts`, `src/worker/client.ts`)**:
  WASM initialization, OPFS SQLite library access, HTTPS peer connections, and
  `trove-ui` sessions (`TroveUiApp`, `TroveUiConnection`, `TroveUiView`,
  `TroveUiInspector`, `TroveUiActionCenter`, `TroveUiViewEditor`) execute inside a
  Dedicated Web Worker rather than blocking the main UI thread. Immutable snapshots
  stream back to React via `StoreAdapter<T>` compatible with `useSnapshotStore`,
  enforcing monotonic per-domain revisions and deterministic clean shutdown (`close()`)
  without resurrection.
- **Explicit capability gating (`src/capabilities.ts`)**:
  - **OPFS Local Mode**: `local_library: true`, `search_ready: true`, local ratings
    and view edits enabled (`LocalSaved` or `PendingSync` when paired), while desktop
    daemon management and directory mount publication remain disabled with explicit
    human-readable reasons.
  - **HTTPS Remote Paired Mode**: `remote_media: true`, `remote_management` strictly
    gated by explicit management authorization, mount publication disabled, and
    read-only remote connections explicitly disable write actions with human-readable
    reasons while keeping browsing available.
  - **Disconnected / Unauthorized**: immediately disables writes, playback, search,
    and job controls with typed `Offline` / `Unauthorized` status badges and clears
    revoked view, inspector, editor, and activity snapshots.

Run the offline Web unit suite and UI TypeScript check with:

```sh
bun run --cwd apps/web typecheck:ui
bun run --cwd apps/web test
```

## Explicit Library MP4 creation

`Make an MP4` opens a source-only Original and calls the generated
`probeVideo`. The user selects actual reported stream indices and explicitly
starts `remoteRemux`; no track is selected by default. Rust retains the opaque
probe, validates the original and producer, and owns the remote command and
weft-ingest publication. The resulting `Remux` media uses the existing pinned Range
reader and video renderer. The original Item and bytes remain unchanged.

The browser retains the pending promise and all handles through navigation,
Cancel and Close. It signals the Original's owned close, awaits the real
command result, closes any late output, and only then disposes the source and
probe. A dropped JavaScript observer is not a remote completion ACK. Errors
and cleanup errors remain observable. This UI does not perform a local remux
or an automatic transcoding fallback.

`e2e/library-remux.spec.ts` requires a provisioned production Host, actual
probe facts, an immutable original and `TROVE_M13_REMUX_INPUT` plus
`TROVE_LIBRARY_TOKEN`. Its contracts exercise explicit selection, output
Range, real frame callbacks/seek and owned close; source-only inspection is
also closed without constructing a renderer. These contracts do not use a
mock Ready or claim NAS execution, physical screen paint or unobserved remote
in-flight cancellation.

## Current surface and source contract

- Local selection retains an immutable `File` snapshot with an opaque unique
  identity. Filename, path and modification time are never used as a content
  hash. Rust selects the reader using platform hints and a bounded image
  probe. Native video uses an object URL for the same retained snapshot.
  File contents are not uploaded. Changing the underlying file may make browser
  snapshot reads fail; the host never silently reopens its path.
- Source callbacks return exactly the original descriptor and at most 256 KiB
  per call. File reads cannot be aborted, so cancellation waits for the actual
  `arrayBuffer()` operation. Range reads abort fetch and drain its reader before
  completing. The host calls `releaseReference` on the cancellation object in `finally` after
  its observer finishes. A cancelled token does not erase a rejected File read
  or a typed integrity/version failure during drain. Only a rejection identical
  to this adapter's aborted fetch signal reason is classified as cancellation.
  Successful File reads check cancellation after length validation. A session
  read requests at most 1 MiB.
- A remote preview requires an explicit same-origin path without credentials,
  query or fragment, a strong quoted ETag, and a fixed size from 1 byte to 8 MiB. Each read
  sends `Range` and `If-Match`, with `credentials: same-origin`, `mode:
  same-origin`, `redirect: error` and `cache: no-store`. The response must be 206
  with the exact ETag, Content-Range, Content-Length and an unencoded body.
  There is no direct CDN fallback, redirect following or renewable URL claim.
  Authentication belongs to the same-origin server session; the UI does not
  accept or store credentials. Deployment must explicitly serve/proxy that
  stable channel on the application's origin.
- Rust reads remote bytes through `readAt`. Each synchronous `copyInto` fills
  an exact subarray of a caller-owned Uint8Array. The image pipeline acquires
  the Rust input lease before assembly, accounts for still-image bitmaps and
  asks Rust for each candidate frame. A derivative-only source stops before
  full input assembly. The platform releases each lease after its pixels or
  buffers are no longer in use.
- Browser decoder scratch and GPU memory remain unknown. Local native video
  reads the File on demand. Remote video uses bounded range reads and MSE.
- The selected backend reports real playback observations. Native media events
  supply play, pause, buffering, ended, rate and seek evidence. A frame callback
  reports presentation to the browser. Physical display remains unmeasured.
- Each handler echoes its request's sequence **and** generation. A seek retains
  the video element and replaces work scoped to the old generation. Rust rejects
  stale reports and publishes whether video controls are available.
- Close keeps the backend stream alive while Rust cancels reads. The backend
  clears the native surface and object URLs before acknowledging `Closed`;
  `session.close()` waits for actual source drain and returns the retained
  `MediaCloseResult`. A fulfilled promise may contain a `firstError`, up to 16
  ordered `cleanupErrors`, and a saturating `omittedCleanupErrors` count. The
  host saves that report and its own cleanup before projecting an error to the
  UI. Final ACK rejection is retained separately and leaves close incomplete;
  it never uses ordinary stale-event suppression. Only an acknowledged backend,
  Rust terminal report and completed host cleanup allow disposal. Page exit
  starts the same cleanup but cannot promise async completion after the browser
  destroys the page. No worker/OPFS state machine has been added.

## Build and validation

Run from the Trove repository root with the checked-in Cargo and Bun lockfiles.
The source resolver uses the exact Weft revision selected by Cargo, including
the matching UniFFI runtime, macros and generator. Required Rust/WASM tools,
Bun and Chrome must already be installed. Set `TROVE_MEDIA_CORPUS` to a prepared
media corpus containing `manifest.json`. Supply the corpus separately using the
fixture identities and checks in
[`e2e/fixtures.ts`](e2e/fixtures.ts). Tests reject missing or mismatched inputs.
Use separate Cargo target directories for concurrent builds. By default the
resolver uses the checkout's Cargo configuration or its assigned task build
root. For a standalone build, `build --target-dir "$PWD/target"` explicitly
selects a checkout-local directory.

The full Chrome suite also needs these inputs before starting the build.

- Set `TROVE_M11_NATIVE_ARCHIVES` to the [Komga archive fixtures](https://github.com/gotson/komga/tree/7f71808798923f91c2166c21d1f70ee31934cd40/komga/src/test/resources/archives). The suite checks both file digests.
- Use the [authenticated Library fixture](../../crates/trove-ffi/examples/web_library_fixture/README.md) for `TROVE_LIBRARY_INPUT`. Pass its temporary credential as `TROVE_LIBRARY_TOKEN` in the test process environment only.
- Provision [Library image and thumbnail inputs](e2e/library-support/README.md) in `TROVE_LIBRARY_ROI_INPUT` and a real remux probe receipt in `TROVE_M13_REMUX_INPUT`. All Library hosts must accept the same test credential.

Run only one preview at a time on ports 4186, 4196 and 4197. For a focused
local change, pass spec paths to `bun run --cwd apps/web test:browser`
after building the contract app. The full suite includes a real five-minute
ticket expiry and fails if any required input is missing.

```sh
export CARGO_BUILD_JOBS=2
export CARGO_INCREMENTAL=0
: "${TROVE_MEDIA_CORPUS:?Set the prepared media corpus directory}"
python3 tools/web-bindings.py sources
python3 tools/web-bindings.py build
bun install --frozen-lockfile
python3 tools/web-bindings.py --offline check
bun run web:typecheck
bun run --cwd apps/web build:contract
bun run web:test
```

The build script neither installs Rust targets nor invokes browser installers.
`--offline` can precede `build` when every dependency is already cached.
The initial host validation passed 18 Chrome contracts on 2026-09-20, including
active-file replacement, type checking and contract/production builds. That
historical run does not establish the current full media matrix.

### Choosing the Rust profile

Regular and UI smoke bindings default to Debug, including the native library
used for UniFFI metadata and the WASM host. Vite production mode keeps that
default. For optimized measurements, explicitly select Release for generation,
verification and each consumer.

```sh
python3 tools/web-bindings.py --offline build --release
python3 tools/web-bindings.py --offline check --release
TROVE_WEB_RELEASE=1 bun run web:typecheck
TROVE_WEB_RELEASE=1 bun run web:build
```

Vite and the video type checker run `--offline check` and append `--release`
only when `TROVE_WEB_RELEASE=1`. Set it for preview, contract builds and
browser tests that use the Release package too. The Python CLI takes the
profile from its flags. A mismatched check fails. To resume Debug work, run
`build` and `check` without `--release` and leave `TROVE_WEB_RELEASE` unset.
For UI smoke, set `TROVE_UI_SMOKE=1` on both Python commands and use Vite's
`--mode ui-smoke`.

### Reusing a package in another worktree

Run `--offline check` to verify an existing local package. In a fresh worktree
with cached dependencies, run `--offline build`. In a managed workspace,
set `TASK` to your registered task name and run each step directly from the
workspace root. The task selects its assigned Cargo build root.

```sh
just wf run "$TASK" webbindings --repo trove -- python3 -B tools/web-bindings.py --offline build
just wf run "$TASK" webcheck --repo trove -- python3 -B tools/web-bindings.py --offline check
```

When the package directory is absent, `build` looks up the whole package by
source and generator inputs, toolchain, Cargo configuration, target, profile
and features. It checks independent provenance and the full file inventory,
copies the package into the receiving checkout, then verifies the browser
exports, WASM, host manifest, lockfile and locked dependency graph against
the local sources. A hit skips generator and native compilation and writes
a fresh local receipt. A miss, rejected entry or existing output directory
uses the generator. Once stored, the package can be reused after the
original worktree is retired.

The cache defaults to `~/.cache/trove/web-bindings` and private provenance
to `~/.local/state/trove/web-bindings-provenance`, respecting `XDG_CACHE_HOME`
and `XDG_STATE_HOME`. Use `TROVE_WEB_BINDINGS_CACHE_DIR` and
`TROVE_WEB_BINDINGS_PROVENANCE_DIR` to override them with separate directories.

### Browser contracts

After building the contract app, run the selected P1 contracts and media/HTTP
regressions with the following command.

```sh
bun run --cwd apps/web test:browser e2e/error-fields.spec.ts e2e/source-errors.spec.ts e2e/media.spec.ts e2e/switching.spec.ts
```

`error-fields.spec.ts` sends generated `MediaError` instances in ordinary
`BackendEvent.Failed` and `BackendEvent.Closed` fields through real WASM, then
checks generated classes in snapshots, state streams and retained close
results, including empty and repeated close, ordered errors across backend and
source cleanup, equal error variants at independent boundaries and overflow.
`host-close.spec.ts` checks the real host's fulfilled-error projection and a
rejected final ACK with a retained incomplete owner. These close-report sources require
centrally regenerated bindings; they have not been run by the source worker.
The host keeps the generated class contract; no cast, string substitute or
alternative business DTO is used.

For the ordinary application, use `bun run web:dev` (127.0.0.1:5186), or
`bun run web:build` followed by `bun run --cwd apps/web preview`
(127.0.0.1:4186). Both serve COOP/COEP/CORP headers. The generated WASM backend
runs in the same browser realm; no worker, SharedArrayBuffer or OPFS requirement
is invented. Actual browser isolation and initialization are checked by the
contracts. Production hosting must serve `.wasm` as `application/wasm`.

## Evidence and limits

`build` invalidates the previous receipt and rejects source changes during
generation or restore. The package and receipt stay in the checkout.

| Mode | Package | Receipt |
| --- | --- | --- |
| Regular | `target/bindings/wasm` | `.artifacts/web/bindings.json` |
| UI smoke | `target/bindings/ui-smoke-wasm` | `.artifacts/ui-smoke-wasm/bindings.json` |

The receipt records `plan.profile`, `cache_key`, `cache_hit` and the path to
the evidence directory. In registered worktrees with an assigned build root,
find `sources.json`, `cache.json` and any generator logs under
`$WEFT_TASK_OUTPUT/web/bindings-<ns>/`
or `$WEFT_TASK_OUTPUT/ui-smoke-wasm/bindings-<ns>/`. Standalone builds put
`bindings-<ns>/` beside the receipt. Browser playback requires separate validation.

Chrome contracts use the actual application and installed `chrome` channel,
one worker, no retries, and no build/install in the runner. A separate
`build:contract` exposes the actual generated session, namespace `ready` promise
and application source adapter for assertions;
it does not substitute Rust or synthesize successful backend observations.
The default build excludes this diagnostic entry. Both builds use the identical
WASM artifact and platform host code.

Contracts check the downloaded WASM bytes against the receipt, media fixture input
hashes/sizes, native image load, actual video playback and seek, stale generation
and sequence rejection, corrupt input, repeated close/reopen and released
resources. A negative test deliberately injects a stale event; it is not
successful playback evidence. The HTTP fixture is a real loopback Node server
on port 4196, reached through the contract preview's explicit same-origin proxy.
It checks actual Range/If-Match requests, serves real corpus bytes and exercises
changed versions, malformed ranges, redirects and cancellation. It does not
replace `fetch`, source callbacks, Rust or the media decoder.

`source-errors.spec.ts` additionally gates the browser File boundary and injects
a rejected `arrayBuffer()` or short result. The actual source adapter, generated
cancellation object, Rust read task, reservations and close remain in use. Its
four contracts cover rejection before cancellation, rejection and integrity
failure after cancellation, and a successful read drained after cancellation.
They require close to wait for the gate, retain real errors on repeated close,
and release the reservation only after drain. This is deterministic platform
fault injection, not evidence of a physical disk failure. The existing real
HTTP slow-response contract separately checks this adapter's fetch abort.

Playwright writes `browser-report.json` and a `browser/` directory with failure
traces and screenshots under `$WEFT_TASK_OUTPUT/web/$WEFT_RUN_ID/` for each
managed run. Without a run ID it uses `web/playwright/` under the task output.
Standalone runs use `.artifacts/web/`. Ordinary app builds have no fixture proxy.
No account, NAS, external CDN, codec matrix, reliable browser RSS or long-video
renewal result is claimed. The 2026-09-20 central run passed generation, type checking, 18 installed-Chrome
contracts and production build. Computer-use verification additionally opened a
local image, replaced the active image directly with a video, observed actual
playback, and closed the session. These checks do not establish the deferred
capabilities above.
