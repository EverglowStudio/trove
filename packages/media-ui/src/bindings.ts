// This module deliberately has no handwritten declarations or mock runtime.
export { ready } from "../../../target/bindings/wasm/src/ffi/browser/index.js";
import type { ready } from "../../../target/bindings/wasm/src/ffi/browser/index.js";
export type {
  ImageState, ImageViewport, ComicError, ComicInfo, ComicIndexPage, ComicReaderState, ComicMode, ComicDirection, ComicTurn,
  BackendCapabilities, BackendEvent, BackendReport, BackendRequest, MediaByteSource,
  MediaCloseResult, MediaCommand, MediaError, MediaReadCancellation, MediaState, SourceDescriptor, SourceRead,
  TroveMediaBuffer, TroveMediaLease, TroveMediaReadTask, TroveMediaSession,
  TroveLibrary, TroveLibraryMedia, LibraryCloseReport, LibraryEntry, LibraryView,
  TroveLibraryVideoProbe, LibraryVideoStream,
  TroveLibraryImage, TroveLibraryImageOutput, LibraryImageView, LibraryImageOutputInfo,
  LibraryImagePlacement, LibraryImageCloseReport,
  TroveLibraryThumbnail, LibraryThumbnailsCloseReport,
  LibraryRangeIo, LibraryRangeIoError, LibraryRangeRequest, LibraryRangeResponse,
} from "../../../target/bindings/wasm/src/ffi/components/trove_ffi/index.js";
export type Api = Awaited<typeof ready>["trove_ffi"];
