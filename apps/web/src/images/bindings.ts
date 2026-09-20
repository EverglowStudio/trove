// Real generated declarations. The main agent registers the additive Rust
// images module and regenerates bindings; no handwritten FFI stand-in is used.
import type { ready } from "../../../../target/bindings/wasm/src/ffi/browser/index.js";
export type Api = Awaited<typeof ready>["trove_ffi"];
export type {
  ImageDecodeRequest, ImageHeader, ImageMetadata, ImagePass, ImageState, ImageViewport,
  TroveImageSession, TroveImageWork, TroveMediaBuffer, TroveMediaLease, TroveMediaSession,
} from "../../../../target/bindings/wasm/src/ffi/components/trove_ffi/index.js";
