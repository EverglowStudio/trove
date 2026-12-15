# Apple image routing reference

The media UI owns the integrated image route and its lifecycle. The implementation
lives in [MediaModel](../../apps/apple/Sources/MediaModel.swift); build and validation
instructions are in [the Apple guide](../../apps/apple/README.md).

The shared `Weft/apple/WeftMedia` / `WeftMediaApple` product remains independent
of Trove. The image pipeline and ImageIO adapter stay in Trove's `Sources/Images`.
The image FFI module is included in the generated Apple/Web bindings. Apple's `native-file-bindings` feature exposes
`openFile`; the image module needs no additional platform feature. The following
notes describe the routing and close constraints.

## Open and dispatch

After `TroveMediaSession.openFile`, assign `session` and start its existing state
stream. Call `opened.selectReader(hint:explicitVideo:)` before attaching a
backend. `MediaFileHint` carries the name, optional MIME and UTType evidence.
The Rust decision identifies an image, comic format, video or ordinary
source. An image uses `ImagePresentation` and its owned `AppleImagePipeline`.
The Rust probe and ImageIO metadata open establish actual support, and
image failures drain through that same owner.

## Rendering

`MediaView` mounts `model.image` and reuses its pipeline's UIImageView.
`ImagePresentation` consumes the image state stream, receives physical layout
and gesture measurements and supplies CADisplayLink timestamps. The first
render waits for a measured viewport. Rust plans the passes, admits frame
work and chooses the animation frame. A derivative request leaves the source
undecoded. A submitted frame records a UIKit assignment.

`ImageIODecoder` reads metadata and decodes on its actor. The MainActor checks
the work generation immediately before assigning the image. Failed candidates
are reported through their work handle so superseded errors cannot interrupt
the next view. Real ImageIO work can continue after task cancellation.

## Close and source scope

The source owner in `MediaModel.performSourceClose` awaits the active image or
comic presentation. Image close stops the display link and cancels the Rust
plan, drains ImageIO, removes pixels and releases data and leases. It then
awaits the Rust image close and finishes the state stream. The source owner
retains the media close result and host cleanup errors. An attached video
backend must acknowledge its own drain before the source can finish closing.

A failure before opening the Rust source releases the security-scoped URL in
the open catch. Once the source exists, the enclosing transition keeps that
scope until source and observer cleanup complete.
