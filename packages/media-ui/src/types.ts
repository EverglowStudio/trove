/**
 * Pure TypeScript structural types for @trove/media-ui.
 *
 * Intentionally decoupled from generated WASM browser bindings so importing
 * @trove/media-ui never triggers WASM module loading or initialization.
 */

export interface FileThumbnailPage {
  index: number;
  pageCount: number;
  start: number;
  end: number;
}

export type MediaPhase =
  | "Opening"
  | "Ready"
  | "Playing"
  | "Paused"
  | "Seeking"
  | "Buffering"
  | "Ended"
  | "Unsupported"
  | "Failed"
  | "Closing"
  | "Closed";

export type PlaybackIntent = "Paused" | "Playing" | "Closed";
export type TrackKind = "Audio" | "Subtitle";

export interface TrackInfo {
  id: string;
  kind: TrackKind;
  label: string;
}

export interface MediaCapabilities {
  kind: "Video" | "Audio" | "Image" | "Comic" | "Unknown" | string;
  durationUs?: bigint | null;
  tracks: readonly TrackInfo[];
}

export interface PlaybackDesiredState {
  intent: PlaybackIntent | string;
  rate: number;
  audioTrack?: string | null;
  subtitleTrack?: string | null;
}

export interface MediaState {
  phase: MediaPhase;
  generation: bigint | number;
  observedPositionUs?: bigint | null;
  canControlVideo?: boolean;
  capabilities?: MediaCapabilities | null;
  desired: PlaybackDesiredState;
}

export type MediaCommand =
  | { tag: "Play" }
  | { tag: "Pause" }
  | { tag: "Seek"; positionUs: bigint }
  | { tag: "SetRate"; rate: number }
  | { tag: "SelectTrack"; kind: TrackKind; id: string | null }
  | { tag: "Close" };

export interface ImageViewport {
  width: number;
  height: number;
  zoom: number;
  centerX: number;
  centerY: number;
}

export interface ImageMetadata {
  width: number;
  height: number;
  frameCount?: number;
  loopCount?: number | null;
}

export interface ImageDerivativeRequirement {
  reason: string;
}

export interface ImageErrorInfo {
  variant: string;
}

export interface ImageState {
  phase: string;
  viewport: ImageViewport | null;
  canAdjustView: boolean;
  metadata: ImageMetadata | null;
  canAnimate: boolean;
  animating: boolean;
  derivative: ImageDerivativeRequirement | null;
  error: ImageErrorInfo | null;
}

export type ComicMode = "Paged" | "DoublePage" | "VerticalStrip";
export type ComicDirection = "LeftToRight" | "RightToLeft";
export type ComicTurn = "Forward" | "Backward";
export type ComicAvailability = "Readable" | "Encrypted" | "Unsupported" | "TooLarge" | string;
export type ComicAccess = "Random" | "SequentialReplay" | string;

export interface ComicCursor {
  archiveKey: string;
  next: number;
}

export interface ComicError {
  variant: string;
}

export interface ComicInfo {
  access: ComicAccess;
}

export interface ComicPageInfo {
  archiveKey?: string;
  entry: number;
  name: string;
  encodedSize?: bigint | number;
  availability: ComicAvailability;
}

export interface ComicIndexPage {
  first: number;
  pages: readonly ComicPageInfo[];
  previous: ComicCursor | null;
  next: ComicCursor | null;
}

export interface ComicReaderState {
  closed: boolean;
  mode: ComicMode;
  direction: ComicDirection;
  first: number;
  pageCount: number;
  visible: readonly number[];
  canTurnBackward: boolean;
  canTurnForward: boolean;
  leftTurn: ComicTurn;
  rightTurn: ComicTurn;
}

/**
 * Runtime API surface provided by an initialized UniFFI WASM module or
 * an injected host/worker bindings implementation.
 */
export interface MediaBindingsApi {
  fileThumbnailPage(total: number, page: number): FileThumbnailPage;
  readonly [key: string]: unknown;
}

export type MediaErrorConstructor = new (...args: never[]) => Error & {
  readonly errorName?: string;
};

export interface MediaBindingsRuntime<TApi extends MediaBindingsApi = MediaBindingsApi> {
  readonly api: TApi;
  readonly trove_ffi: TApi;
  readonly UniffiError: MediaErrorConstructor;
  readonly closeRuntime: () => Promise<void> | void;
  readonly releaseReference: (handle: unknown) => void;
}

export type MediaBindingsLoader<TApi extends MediaBindingsApi = MediaBindingsApi> =
  () => Promise<MediaBindingsRuntime<TApi>>;

export type Api = MediaBindingsApi;
