# M06 / M08 Apple route handoff

M11 now owns the integrated image route and its lifecycle. The patch below is a
historical handoff against the stated source snapshot, not a patch to apply to the
current host. Real Apple generation, pixels and close evidence are recorded in
the workspace M08/M11 acceptance documents.

`apple-image-route.patch` is a source-only routing patch for the M06 owner to
merge. It adds image insertion points to the existing `MediaModel.swift` while
preserving M06's video branch; it has **not** been applied, compiled or run.
The read-only source snapshot SHA-256 was `744d80ef8d1ad52ae5af4d39fb66be5926a23a6507f6d1b08de7b29ded07324e`.
If M06 has already edited the same method, use these insertion points rather
than replacing its current implementation with the older snapshot.

Apply only after the main agent integrates M08's additive image FFI module and
regenerates the real bindings. Existing M04/M05 FFI signatures do not change.
There is no compatibility shim, mock declaration, or second binding crate.
M06's shared `Weft/apple/WeftMedia` / `WeftMediaApple` product remains independent
of Trove. M08's image pipeline and ImageIO adapter stay in Trove's `Sources/Images`.

As checked on 2026-09-20, the central Trove FFI root does not yet register
`images`, and its real WASM declarations contain no `TroveImageSession`,
`TroveImageWork`, `ImageState` or `isImageSource`. The current generated media
surface therefore cannot compile this connection yet. The main agent must
merge the Weft image module, register the additive Trove FFI module, and generate
the real Apple/Web bindings. Apple's `native-file-bindings` feature exposes the
existing `openFile`; the image module needs no additional platform feature.

## Open and dispatch

After `TroveMediaSession.openFile`, assign `session` and start its existing state
stream. Reuse M06's `MediaSelectionKind(url:)` routing hint **before** any
`attachBackend`. The patch adds the image branch before the existing video branch:

```swift
if selectionKind == .image {
    let pipeline = try AppleImagePipeline(media: opened)
    imagePipeline = pipeline
    imageState = pipeline.snapshot()
    // Consume pipeline.image.states() into the published ImageState.
    try await pipeline.load()
} else if selectionKind == .video {
    // M06's existing video branch and its single attachBackend stay here.
}
```

An ordinary/unknown source does neither. The URL type selects the owner; it is
not a claim of decoder support. `load()` performs the Rust source probe and
real ImageIO metadata open. An unsupported/mislabeled image or a thrown read
error stays on the image failure/close path and must not fall through to video.
Apple does not need a second classifier read. The additive `isImageSource`
helper remains available for the browser's source-byte routing.

The patch stores the pipeline before awaiting load so the owning lifecycle can
close partially opened resources. `load` reads/probes/opens the real decoder;
it does not fabricate a frame or `Playing`. The first real render waits for the
mounted surface's measured viewport. Use `imagePipeline != nil` as the product
route when showing image controls/state; a historical closed ImageState alone
must not select the image UI for a later ordinary source.

## MediaView / surface insertion points

M06 owns `MediaView.swift`; the patch intentionally does not edit it. In its
surface section, before the video surface branch:

- If `model.imagePipeline` exists, mount that pipeline's existing `imageView`
  through the host's UIViewRepresentable/container. Do not allocate another
  UIImage decoder or pull pixels through FFI.
- After layout and on resize/zoom/pan, call `pipeline.setView(ImageViewport)`.
  Width/height are actual physical pixels, at most 4096 per dimension; zoom is
  1...64 and centers are 0...1. Use the mounted view's display scale, not a fixed
  placeholder size. The Rust planner selects fit before visible detail.
- Feed one host CADisplayLink's actual `timestamp` to
  `try await pipeline.tick(timestamp:)`. Do not derive a frame index in Swift.
  `try pipeline.setAnimating(true/false)` changes Rust intent. Stop the clock
  before close and on host suspension. The pipeline already serializes actual
  ImageIO work; task cancellation must not be treated as decoder completion.
- Render `model.imageState` directly. Show its `derivative.reason`/header layout
  when `DerivativeRequired`. An image `Submitted` receipt is a UIKit assignment,
  not a video event or proof that the display has painted.

The model patch adds just `imagePipeline`, `imageState`, and an independent
coalescing image stream consumer, using the existing observation identity.
It does not add a second Swift image business state machine.

## Close and source scope

The ordering in `closeRuntime` is deliberate:

1. Stop the image display clock; `imagePipeline?.image.beginClose()` invalidates
   image requests immediately. Begin the existing source close command too.
2. Cancel/await the optional bounded source read and `releaseBytes()`. Otherwise
   the `HeldBytes` lease owned by MediaModel can deadlock `pipeline.close()`.
3. Await `pipeline.close()`: real ImageIO work drains, source/UIImage/Data are
   released, then Rust's image/source close finishes. Drain/close the image
   state stream and release its pipeline reference. Retain the first error.
4. M06 drains its video adapter at this same boundary for the video branch.
   Then await the existing source close and media stream cleanup.
5. Only then end the security-scoped URL lifetime.

M06 already guards the open-error catch with `session == nil`. Preserve that
guard: decoder open can throw **after** the Rust source exists. The enclosing
transition calls `closeRuntime`; `releaseSecurityScope()` must not run early in
that case. A failure before a session was created still releases the scope in
the open catch.

M06's generated Data + Rust buffer/lease retained by a `bytesNoCopy` deallocator
matches the same ownership contract: `finish()` releases only an in-flight slot;
resident accounting survives until AVFoundation's actual final ownership is
released. The image path separately retains its bounded assembled input and
lease through ImageIO drain. No shared Weft code imports `TroveFfiApple`.
