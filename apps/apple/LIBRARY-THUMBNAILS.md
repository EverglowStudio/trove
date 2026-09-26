# Visible Library thumbnails on Apple

The formal Library directory consumes the generated Rust thumbnail contract.
It uses the existing Library, Host, remote control, cache and media budget.
There is no Swift derivation queue, timer, polling, source cursor or local-file
fallback. The separate local file picker's thumbnails are unchanged.

This source uses the actual `thumbnail-swift-declarations-01` declarations:

- Swift SHA-256: `69795b5337c7935345605f039cbfb4ab08d4e493d75abee8fc6560f1d910907c`.
- Fixed Weft: `7fe76be2ccd36ca95b764aebf42a5de1c49b6034`.
- `setVisibleThumbnails(expectedPageRevision:entries:) throws -> UInt64`.
- `thumbnail(visibleEpoch:index:) throws -> TroveLibraryThumbnail` for a Ready row.
- `closeThumbnails() async throws -> LibraryThumbnailsCloseReport`.
- The original `LibraryView` stream also supplies `thumbnails`; no second Library
  observer or reconstructed business phase is introduced.

## Visibility and currentness

`LibraryThumbnailViewport` measures the existing Form's viewport. Directory
rows report rectangles in that coordinate space, tagged with the real page
revision. Only positive finite intersections from the current page qualify;
row construction and prefetching do not qualify. Current Rust page order selects
at most four image candidates. The complete `LibraryEntry`, including its entire
`LibraryFile`, goes to Rust. Entry identities keep aliases distinct. MIME and
filename are rendering hints; only Rust can produce Ready or a typed failure.

Swift retains the latest measured identities, live platform owners and their
close tasks. Rust owns admission, revalidation, source/output identity, epochs,
control settlement and all pending/live/draining slots. A pending window hides
existing images; valid outputs reuse their existing decoder and UIImage after
revalidation. An unchanged visible set does not retry a failed row. Errors use
the existing fixed-size thumbnail placeholder so an error cannot keep changing
the viewport and inadvertently trigger new derivations.

Withdrawing the visible set synchronously seals Rust outputs and starts a
window close. If the directory reappears during that drain, its measured rows
wait for the Rust `closing = false` stream event. There is no Busy retry loop.
Navigation, refresh and exact-anchor watch behavior remain in Rust.

`LibraryThumbnailSurface` takes only an actual Ready output. Its media uses
`ImagePresentation(clock: false)`, `AppleImagePipeline` and `ImageIODecoder`.
The bounded published image is decoded once at its actual oriented dimensions;
the 40-by-48-point UIImageView fits it without another derivation. Rust's original
image-work guard protects UIImage assignment. The view stays hidden until the
thumbnail's `ensureCurrent(visibleEpoch:)` succeeds immediately before attachment
and visibility on MainActor, with no suspension between guard and commit.

## Ownership and foreground work

Rust retains the existing limits: four visible requests and five total pending,
live or draining media. A Ready surface keeps its real input and pixel leases.
Yielded/Closing states immediately hide it and start its existing decoder/UIImage
close pump, independently of the waiting foreground future. Actual media close,
not hiding the view or cancelling a Swift observer, returns the slot.

`LibraryPresentation` feeds thumbnail updates from its existing stream. Its
`beginClose` starts platform drains before beginning the existing Library close;
the retained close task then observes thumbnail and Library completion. Each
surface closes its decoder and releases UIImage/input/pixel leases before
awaiting its output close and disposing its media observer. The owner keeps the
Rust report, first operation failure and platform cleanup errors. Repeated close
observers share the same task; cancelling an observer cannot cancel cleanup.

The original `MediaModel` continues to own background, root replacement, local
file replacement and cooperative Quit. Its implementation, ROI renderer, image
pipeline and original contracts are unchanged. Local iOS/macabi derivation
continues to return Unsupported. Pair uses the real remote path.

## Direct contracts and coordinator inputs

All contracts below are source-only until the coordinator builds and runs them.
They create no database, pairing, media fixture or fake FFI handle. Missing
manifests fail rather than silently substituting Local or skipping a positive
case. Original tests and timeout budgets are untouched. New asynchronous waits
use the existing Library contract's 20-second deadline and 10-ms test-only wait;
production contains no polling.

`LibraryThumbnailVisibilityContracts` has three geometry contracts: positive
intersections versus prefetched/touching rows; current-page order and distinct
aliases within the four-row cap; and invalid/unmounted geometry.

`LibraryThumbnailContracts` has five real contracts:

1. Local Unsupported, no fabricated surface, and the same error on repeated owned close.
2. Real Pair CPU pixels through ImageIO, a second alias without re-decoding the
   first live surface, and synchronous rejection of a decoded stale attachment.
3. A cancelled close observer while a real read buffer holds the media open;
   release of that buffer then produces the same retained close report.
4. Four decoded thumbnails plus Original, followed by real ROI Preview and
   Detail. Preview closes Original and occupies its slot. Detail must then yield
   a thumbnail, drain its real pixel leases, and only afterwards reserve that
   slot. The request is issued once, with no Busy retry.
5. The product directory in the same Form viewport: actual measured rows,
   withdrawal, remount while a real buffer holds the old lifetime draining,
   stream-driven readmission and the unchanged product background close path.

The Local case reads the existing `TROVE_M12_LIBRARY_MANIFEST` fields `root`,
`workspaceId`, `mediaFolderId` and `imageItemId`.

Pair cases require `TROVE_M13_THUMBNAIL_PAIR_MANIFEST`, a path to a coordinator
supplied manifest with those four fields plus:

- `pairingId`: an existing authenticated pairing; the backend remains alive
  through all owned closes.
- `thumbnailEntryIds`: exactly four distinct, existing entry IDs for the same
  `imageItemId`, all in the current first directory window. They must be the
  first image rows in the small test directory so the product Form exposes
  actual image rows in its viewport. The tests resolve full entries from Rust;
  they do not construct them from these IDs.
- `previewQuadrantRgba`: four RGBA arrays bound to this exact Pair image, in
  top-left, top-right, bottom-left, bottom-right order. They use the original
  ImageIO contract's RGB tolerance of 18 and alpha tolerance of 1. For alpha
  images the oracle is premultiplied, matching `AppleImageEvidence`.

The target already includes `Sources/**` and `Tests/**`; no Project, dependency,
binding-generation or fixture-tool change is required by this patch. The parent
queue owns fixture preparation, actual generation/build, Catalyst/Simulator
execution and UI observation. These contracts check real CPU surfaces and owned
lifecycle; they do not claim compositor paint or independently mutate a source
to reproduce Rust's existing watch/version contracts.
