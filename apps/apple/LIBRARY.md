# Apple Library consumer

The Library consumer opens existing stores in the media host. The initial
source-only integration used Trove `4bf0a4a7eedc437420e62668a58a197f40b9f168`;
that preparation was not build or runtime evidence. Generate real bindings from
the current checked-in dependency graph before validating this consumer.
No binding shim or fake Library object is included.

## Entry and selection

Open **Library → Open an existing Library**, choose its provisioned root folder
(or enter its path), and enter the workspace ID. Local and an existing pairing ID
map directly to Rust `LibraryLocation`. This entry neither provisions a root nor
creates pairings. A directory picker grants access only while the actual owned
Library is alive; Rust receives the root path and owns all storage access.

The browser observes `snapshot()` and `states()`. Roots, folder selection, next
page and refresh call Rust directly. Each page replaces the previous page; the
64-entry bound, cursor, watch invalidation, metadata checks and close state belong
to Rust. Graph aliases use their independent `entryId` for row identity. The UI
does not infer a parent hierarchy or accumulate every visited page.

Selecting a file captures that rendered `LibraryEntry` and passes its exact
`itemId`, `file.hash` and `file.size` to `openItem`. It does not refresh a row to
silently accept another version. The returned `TroveLibraryMedia` stays retained
alongside `media()` until the renderer has drained. `info()` supplies the name,
MIME and representation; the existing image classifier, ImagePresentation,
ComicPresentation and AVFoundation bridge consume the same MediaSession.
Name/extension and MIME are renderer hints, never proof of format support or Ready.
An unavailable Library selection never falls through to the isolated local sample.

**Choose File** continues to use the existing security-scoped native file path,
including a user-selected mounted FSKit URL. Library media never call `openFile`,
read a CAS pathname, construct a descriptor or manufacture Ready in Swift.

## Lifetimes

Closing a media source or selecting another Item releases thumbnails, image/comic
surfaces and pixels, read buffers/leases, and real video backend resources. The
backend stream stays alive through its actual Closed acknowledgement. MediaSession
and LibraryMedia are then awaited; this path does not close the Library or siblings.
A failed file open also leaves the directory owner available for another selection.

Close Library, choosing a local file, opening another root, background and the
existing Catalyst Quit command use the total-close path. `beginClose()` first stops
Rust admission. Swift retains the Library and root scope, drains its platform media,
then awaits Library close. Rust owns cache, Client and Host ordering. All cleanup is
attempted after an error. The typed close report remains visible, with Client local
drain and cleanup acknowledgement kept separate. A false cleanup acknowledgement
does not become a local drain error. Foreign stream disposal is not a drain receipt.
Close observers await retained tasks; cancelling one observer does not cancel the
underlying owned completion.
An open or classification cancelled by total shutdown still enters this drain path;
expected Closed/Cancelled admission results do not invent a host failure.

After background closure, becoming active reopens the configured Library at its
Rust root page. The user chooses a fresh row; Swift does not reuse an old cursor or
silently replace an old file version. Closing just the source keeps the Library
and selected row, so Open can request the same expected version again. The current
app scene and cooperative Quit hooks need no additional App or Host.

## Required generated surface

The source consumes the actual Library media declarations in `trove-ffi/src/library.rs` and
`library/types.rs`. Spellings below follow the existing generated `openFile`,
stream and record conventions and the real Swift generator templates. The existing
Apple package inspected for this work did **not** contain Library declarations.
The coordinator must generate and check these exact members; this list is not a
replacement binding:

- `TroveLibrary.openExisting(root:workspaceId:location:) async throws`,
  `snapshot()`, `states() -> UniFfiStream<LibraryView>`,
  `showDirectory(parentItemId:)`, `nextPage()`, `refresh()`,
  `openItem(itemId:expectedHash:expectedSize:) async throws`, `beginClose()`,
  `close() async throws -> LibraryCloseReport`.
- `TroveLibraryMedia.media()`, `info()`, `beginClose()`, `close() async throws`.
- `LibraryLocation.local`, `.pair(pairingId:)`; `LibraryItemKind.folder` and `.file`.
- `LibraryView.revision`, `parentItemId`, `entries`, `through`, `hasMore`, `loading`,
  `closing`, `closed`, `error`.
- `LibraryEntry.itemId`, `entryId`, `displayName`, `kind`, `file`;
  `LibraryFile.hash`, `size`, `mediaType`.
- `LibraryMediaInfo.itemId`, `entryId`, `displayName`, `file`, `representation`.
- `LibraryCloseReport.firstError`, `cleanupErrors`, `mediaDrained`, `cacheClosed`,
  `clientLocalDrained`, `clientCleanupAcknowledged`, `hostClosed`.
- The existing error-enum convention, including `LibraryError.InvalidInput` and
  `.VersionChanged`, and existing `Representation`/media/image/comic/video objects.

There is no public Apple start/query/select-Ready API in this freeze. The native
Rust `derive_image`/`open_ready` composition is private to Rust. The existing image
UI therefore continues to report when a derivative is required; this change does
not claim that Swift can request or choose a derived preview. No iOS NAS, remote
derivation, Pair network runtime, FSKit product playback or on-screen result is
established by these sources.

## Prepared consumer contracts

`Tests/LibraryMediaContracts.swift` is picked up by the existing `Tests/**` Tuist
target. The four contracts cover actual Rust page replacement/refresh through
states; pinned hash/size and sibling independence; cancellation of a close observer
while a real buffer remains held; and the product's image/comic/video path, source
close, bounded bytes, background total close and root reopen. They contain no fake
FFI handles, Ready records, source callbacks or in-Swift database setup.

Before running them centrally, provision a new isolated native Library through
the existing Rust Host/import APIs, close its provisioning owner, and provide:

- One root folder containing exactly 65 child entries, for the 64 + 1 page contract.
- A separate root media folder with four locally Ready files: an opaque file of at
  least 256 KiB, one supported image, a CBZ with at least two valid image pages, and
  an AVFoundation-compatible MP4 with observable frames.
- A JSON manifest outside the CAS, supplied to the test process through
  `TROVE_M12_LIBRARY_MANIFEST`. Required keys are `root` (absolute path accessible
  in that app container), `workspaceId`, `pageFolderId`, `mediaFolderId`,
  `bytesItemId`, `imageItemId`, `comicItemId`, `videoItemId`, `prefixSha256` (actual
  first 256 KiB of the opaque file), `imageWidth` and `imageHeight` (oriented size).
  Item IDs and file identities must come from the real import results. The root
  must not be open in another Host. Use separate fixtures for separate platforms.

Fixture generation and copying into a simulator container belong to the central
queue; this worker did neither. Missing fixture configuration fails explicitly.
The tests do not claim real metadata replacement, Pair expiry/offline recovery,
watch invalidation caused by an external writer, backend failure injection or
screenshots. Those remain separate central acceptance cases, as does regression
coverage of the existing local/FSKit picker and its security scope.

## Coordinator commands (not executed here)

After Rust integration and source pin resolution, reuse the assigned shared target
and the existing workflow in `README.md` and `VIDEO.md`:

```sh
python3 tools/apple.py --offline sources
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

Then run the existing `TroveVideoContracts` scheme with
`-only-testing:TroveVideoTests/LibraryMediaContracts`, pass the actual manifest to
the test process, disable parallel testing, and use at most two build jobs. Record
the exact test environment forwarding mechanism and xcresult independently for
each target. Retain the existing media/picker tests for the touched lifecycle path.
Generation, compilation, contract execution and visible product interaction are
distinct evidence; this handoff supplies none of those runtime results.

## Explicit remote Remux (remote media derivation source-only addition)

**Probe tracks for MP4** is available for any file row with file metadata,
including an extensionless name or generic MIME. Rust Probe determines the actual
content; name and MIME remain renderer hints. It drains the previous renderer,
opens the captured row's exact Original as a source only, and calls the
actual generated `probeVideo(original:)`; it does not require the original
container to be playable. The opaque `TroveLibraryVideoProbe` remains owned with
that Original and Library. Its synchronous `streams()` supplies actual indices,
kind, codec, time base and optional dimensions, sample rate and channel count.
The draft starts empty. Choose 1–8 real tracks (indices at most 127; `Other` is
not selectable), then explicitly **Create and play MP4**. Swift sends the sorted,
unique indices to `remoteRemux(probe:streams:)`; Rust owns validation, control
limits, foreground admission, publication and cancellation reconciliation.
Local without a remote capability returns typed `Unsupported`.

A returned Library media owner means remote creation completed; renderer Ready
is a separate observation. The result goes directly to the existing renderer and
Range path using Rust's `video/mp4` media representation. Original Item, Entry,
name and expected file remain unchanged. **Open original** reopens that exact
row, including an originally unsupported container. There is no fallback,
transcoding, output-Item selection or fabricated Ready record in Swift.

Cancel, source close, Library close, background and cooperative Quit signal the
retained Original immediately and keep the current waiter until cleanup finishes.
An idle probe also owns its source until close. A late output is closed even if
it never reached a renderer. Operation failure stays primary; cleanup failures
are retained separately. Existing media/backend close ordering, image behavior,
thumbnail admission and budgets remain in place. Foreign observer disposal and
TCP disconnect are not remote drain acknowledgements.

`Tests/LibraryRemuxContracts.swift` adds five real consumer contracts: Local
Unsupported with source drain; Pair Probe/explicit selection/Remux/play/seek and
Original reopen; idle-probe cancel plus background close; pending-transition
pre-admission cancellation; and cancellation of a close observer while an actual
Pair Range buffer is retained. No fake FFI object, player result or server is
used. The Pair tests consume `TROVE_M13_REMUX_PAIR_MANIFEST`, a JSON receipt with
`root`, `workspaceId`, `pairingId`, `itemId`, `original: {hash, size}`,
`streams: [{index, kind, codec}]` and `seekUs`. Size and seek are decimal strings;
index is a JSON integer and kind is `Video`, `Audio`, `Subtitle` or `Other`.
The supplied SavedV05 has fourteen actual tracks and a 20,000,000 µs seek target.
The original Item must be on the initial root page. No extra manifest keys are
required. The Local negative uses `TROVE_M12_LIBRARY_MANIFEST`'s existing Local
video entry; a Pair client root is not assumed to contain that remote Item locally.

Provision a fresh platform-specific fixture centrally and keep its actual Host
alive for the run. Earlier manifest hashes identify preparation inputs, not a
promise that their old endpoints remain alive. Set
`-only-testing:TroveVideoTests/LibraryRemuxContracts`, disable parallel testing,
enable test timeouts and allow at most 600 seconds per new contract. Remote
creation waits separately for up to 260 seconds (Rust's unchanged 240-second
control limit plus 20 seconds for handoff); renderer and ordinary close predicates
retain a 20-second limit. A timeout fails and does not establish drain. Existing
tests and their deadlines are unchanged. These new sources have not been compiled
or executed; actual Accepted/late-output races, injected cleanup errors, OS
background expiry, NAS and visible device playback remain separate evidence.
