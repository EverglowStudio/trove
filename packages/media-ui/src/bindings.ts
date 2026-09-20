// This module deliberately has no handwritten declarations or mock runtime.
export { ready } from "../../../target/bindings/wasm/src/ffi/browser/index.js";
import type { ready } from "../../../target/bindings/wasm/src/ffi/browser/index.js";
export type {
  ImageState, ImageViewport, ComicError, ComicInfo, ComicIndexPage, ComicReaderState, ComicMode, ComicDirection, ComicTurn,
  BackendCapabilities, BackendEvent, BackendReport, BackendRequest, MediaByteSource,
  MediaCommand, MediaReadCancellation, MediaState, SourceDescriptor, SourceRead,
  TroveMediaBuffer, TroveMediaLease, TroveMediaReadTask, TroveMediaSession,
} from "../../../target/bindings/wasm/src/ffi/components/trove_ffi/index.js";
export type Api = Awaited<typeof ready>["trove_ffi"];
