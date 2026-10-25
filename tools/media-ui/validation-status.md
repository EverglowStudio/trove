# Archive close: cancel an admitted archive before awaiting its page reader

This is the coordinator-selected P1-01 fix after the sole media UI R1. P2-01 (Web
non-first-page strip positioning) remains backlog and is not changed. No new
review, FFI method, backend behavior, dependency, pin or timeout is introduced.
This addendum updates the close ordering described in the original candidate
README; the original 27-file/53-frozen-file manifest remains immutable.

## Change

After archive admission, both `BrowserComicReader` and `ComicPresentation` now
start and retain the existing `TroveComicSession.close()` operation **before**
awaiting the pending render/page reader. The archive reader's actual `ArchiveSession.close()`
first runs its private `begin_close`, cancelling page jobs and their source reads,
then waits for real media cleanup. There is no public archive reader `begin_close` to export
and no additional FFI abstraction is needed. The only Rust delta is the existing
close method's ownership documentation.

The UI still awaits rendering, drains every returned image/page owner, and then
awaits the same archive-close operation before discarding archive/media handles.
The Apple inner Task is awaited, never detached or cancelled to abandon a drain.
Creating that Task is not considered evidence that cancellation has started.
Expected Cancelled/Stale/Closed signals remain non-failures; genuine late page
errors during retirement are retained as well as the archive/source close error.

Returned image pixels may finish their own real drain while a different,
uninterruptible page File read is still pending. Its I/O reservation must remain
charged and the parent close must remain incomplete until that read really ends.
No resource refund or handle disposal substitutes for either kind of drain.

## Focused contracts prepared, not executed

`apps/web/e2e/comic-close.spec.ts` adds four cases using the unchanged, hashed media fixture
`comic/pages.cbz`. Each first completes the real natural index and displays the
first page's actual RGB quadrant pixels, then arms a gate and selects double-page
mode. Page zero returns from the actual archive reader cache and displays real pixels again;
the second page's source read is the only blocked payload. This is independent
of the previous slow-Range classifier test.

| Cases | Required observation |
| --- | --- |
| Product Close and actual picker replacement during real HTTP body read (2) | Exact Range/ETag/206, one payload byte then pending reader; product Close/replacement aborts the real fetch signal and server connection without releasing the response gate; old root media closes with null error, zero compressed/decoded/in-flight/resources, no old canvas, actual disposal; replacement displays real RGB pixels |
| Product Close and picker replacement during uninterruptible File read (2) | Source remains active and parent reaches Closing while the File gate is held, with nonzero I/O budget and no close result/disposal; returned image really clears its canvas; injected File-boundary NotReadableError after gate release becomes actual generated MediaError.Io through the unchanged source adapter and remains in the old close receipt; replacement preserves the previous-close error banner and final drain |

The File fault is explicitly a negative boundary injection, following the frozen
Web host source-error pattern; it is not a fabricated archive, decode or success event.
HTTP cases use the existing contract-only proxy at `__video-contract__` / port
4197. No Web video fixture, spec or proxy configuration changes. The observer forwards
actual fetch/reader/session calls and records their real results; it does not
replace returned bytes or manufacture backend events.

`apps/apple/Tests/ComicCloseContracts.swift` adds two cases over the same original
CBZ through the actual generated `MediaByteSource` callback and native FileHandle
reads. They mount the real Comic reader, finish the index and verify real RGB
pixels, then block the next page read after its native handle is opened.

The caller starts product `ComicPresentation.close()`. Before releasing the
File gate, the test must observe the **actual generated**
`MediaReadCancellation.cancelled()` completion and `isCancelled() == true`.
It then requires parent Closing, no close result, nonzero retained I/O budget,
no completed close and no source close. These assertions would time out with the
original await-rendering-before-cancel ordering; Task creation alone cannot pass.
Only then may the gate release. One case finishes the real File read; the other
closes the held FileHandle before its read, producing a native I/O failure. Both
require final zero budget/resources and actual pixel cleanup. The error case
also requires ComicError.Io, the underlying MediaError.Io close result and the
same errors from repeated close. A returned page's handles are retained in the
test for post-close inspection, with no early disposal used to unblock cleanup.

Apple cases exercise the exact product reader close path and actual native I/O;
they do not claim a real system-picker replacement or OS background action.
Those product interactions remain part of the original central UI observation
scope. The existing Apple 15-second predicate deadline, xcodebuild 60-second test
allowance and browser 60-second test / 10-second assertion deadlines are unchanged.
Test cleanup releases gates only after assertions have ended and cannot turn a
timeout/failure into a passed close.

## Exact central commands

Run from the integrated Trove root, after the coordinator applies this delta to
the initial candidate and completes the already required root registration and
formal generation. The current published Weft supplied by the coordinator is
`160c6c19d3bf4cf313ad2ba36ac645c8fa93784a`; image pipeline/archive reader Rust source is unchanged from
the original candidate's `86f3d2204c1cb97570a6793ebf5bd7c46d514ea5`. The worker
does not change the revision or lock. Keep the same centrally assigned shared
Cargo target and installed dependencies, with no concurrent heavy work.

```sh
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
: "${TROVE_MEDIA_CORPUS:?Set the prepared media corpus directory}"
export TROVE_MEDIA_CORPUS
python3 tools/web-bindings.py --offline build --target-dir "$CARGO_TARGET_DIR"
bun run web:typecheck
bun run --cwd apps/web build:contract
bun run --cwd apps/web test:browser comic-close.spec.ts
```

The last command runs exactly the four new Chrome cases. If bindings for these
exact integrated source hashes were already generated centrally, reuse their
valid receipt; no FFI declaration changed in this fix. The original ten new media UI,
eighteen Web host and selected Apple video/Web video regressions remain covered by the original
README's commands and queue decisions; this focused invocation does not replace
them or reopen their review.

Stage the original `comic/pages.cbz` in the simulator test host's Documents/M11
directory (same staging as the original MediaUIContracts). Its required SHA-256
is `0fda8da4a0a75021bf2b42a602f0cf9248eb7d71a283c54d25b08b729d177cd5`.
Use the central `TROVE_M11_CORPUS` test-process environment alternative only if
its propagation to the actual simulator test process is configured. After
formal bindings and the generated project include the new test source:

```sh
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
xcodebuild -workspace apps/apple/Trove.xcworkspace -scheme TroveVideoContracts \
  -configuration Debug -destination "platform=iOS Simulator,id=$TROVE_SIMULATOR" \
  -derivedDataPath apps/apple/.build/DerivedData-video-tests -jobs 2 \
  -parallel-testing-enabled NO -maximum-concurrent-test-simulator-destinations 1 \
  -test-timeouts-enabled YES -default-test-execution-time-allowance 60 \
  -only-testing:TroveVideoTests/ComicCloseContracts \
  CODE_SIGNING_ALLOWED=NO CODE_SIGNING_REQUIRED=NO test
```

This invocation runs the two new Apple cases. Reuse any already valid central
generation/build evidence only when its inputs match. Record actual token
cancellation, the retained-during-drain assertions, old close error, final
budgets, original corpus hash, source hashes, command logs/xcresult and the Web
Range receipt. No execution, typecheck, build, installation or new review was
performed by the worker for this fix.
