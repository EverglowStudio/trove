import { mediaError } from "./errors.ts";
import { ready, UniffiError, releaseReference } from "@trove/media-ui/bindings";
import type {
  Api, ComicDirection, ComicFormat, ComicMode, ComicTurn, ImageState, ImageViewport, MediaCloseResult,
  MediaCommand, MediaState, TroveLibrary, TroveLibraryMedia, TroveMediaSession,
} from "@trove/media-ui/bindings";
import { LibrarySelections, type LibrarySelection } from "./library/selection.ts";
import { createSource } from "./source.ts";
import type { SourcePresentation, SourceInput } from "./source.ts";
import { HtmlSurface } from "./surface.ts";
import { isImageExtension } from "./images/selection.ts";
import { BrowserImageView } from "./reader/image-view.ts";
import { BrowserComicReader } from "./reader/comic-reader.ts";
import type { ComicViewState } from "./reader/comic-reader.ts";
import { CloseErrors } from "./close-result.ts";
import type { BackendCloseResult } from "./close-result.ts";

type SourceCloseResult = ReturnType<CloseErrors<unknown>["snapshot"]> & {
  media: MediaCloseResult | null;
  backend: BackendCloseResult | null;
  host: ReturnType<CloseErrors<unknown>["snapshot"]>;
  backendStreamError: unknown;
  libraryObservationError: unknown;
  complete: boolean;
};

interface HostView {
  runtime: "loading" | "ready" | "unavailable";
  state: MediaState | null;
  image: ImageState | null;
  comic: ComicViewState | null;
  route: "source" | "image" | "comic" | "video";
  selectedId: string | null;
  libraryInfo: ReturnType<TroveLibraryMedia["info"]> | null;
  busy: boolean;
  issue: string | null;
}
interface Attachment {
  session: TroveMediaSession;
  source: SourcePresentation;
  library: { selection: LibrarySelection; media: TroveLibraryMedia } | null;
  surface: HtmlSurface | null;
  image: BrowserImageView | null;
  comic: BrowserComicReader | null;
  states: ReturnType<TroveMediaSession["states"]>;
  requests: ReturnType<TroveMediaSession["attachBackend"]> | null;
  statePump: Promise<void>;
  backendPump: Promise<void>;
  dispatch: Promise<void>;
  retiring: boolean;
  cancellingStreams: boolean;
  streamErrors: CloseErrors<unknown>;
  backendStreamError: unknown;
  backendStreamReported: boolean;
  closing: Promise<SourceCloseResult> | null;
}

/** Owns browser lifetimes and mirrors Rust snapshots; it stores no playback state. */
export class WebMediaHost {
  private api: Api | null = null;
  private active: Attachment | null = null;
  readonly selections = new LibrarySelections();
  private view: HostView = { runtime: "loading", state: null, image: null, comic: null, route: "source", selectedId: null,
    libraryInfo: null, busy: false, issue: null };
  private listeners = new Set<() => void>();
  private lifecycle: Promise<void> = Promise.resolve();
  private lastSource: SourcePresentation | null = null;
  private lastClose: SourceCloseResult | null = null;
  private stopped = false;
  private boot = ready.then(value => {
    this.api = value;
    this.publish({ runtime: "ready" });
  }, () => this.publish({ runtime: "unavailable", issue: "The media runtime could not start. Reload this page after the application has been prepared." }));

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };
  getSnapshot = (): HostView => this.view;

  private publish(patch: Partial<HostView>): void {
    this.view = { ...this.view, ...patch };
    for (const listener of this.listeners) listener();
  }

  private enqueue(operation: () => Promise<void>): Promise<void> {
    this.publish({ busy: true, issue: null });
    const next = this.lifecycle.then(operation).catch(error => {
      this.publish({ issue: this.describe(error) });
    });
    this.lifecycle = next;
    void next.then(() => { if (this.lifecycle === next) this.publish({ busy: false }); });
    return next;
  }

  open(input: SourceInput, id: string, mount: HTMLElement): Promise<void> {
    this.selections.clear();
    return this.enqueue(async () => {
      await this.boot;
      if (!this.api || this.stopped) return;
      try { await this.closeActive(); }
      catch (error) { this.publish({ issue: `The previous media closed with an error. ${this.describe(error)}` }); }
      if (this.active) return;
      const source = createSource(this.api, input);
      let session: TroveMediaSession;
      try { session = this.api.TroveMediaSession.openSource(source.callback); }
      catch (error) { await source.callback.close(); throw error; }
      source.bindSession?.(session);
      this.attach(session, source, id, mount, null, "videoChannel" in input);
    });
  }

  /** The queued open owns a supplied remux output even if the selection is already stale. */
  openLibrary(selection: LibrarySelection, output: TroveLibraryMedia | null = null): Promise<void> {
    return this.enqueue(() => this.selections.open(selection, output, async () => {
      await this.boot;
      if (!this.api || this.stopped || !this.selections.isCurrent(selection)) return false;
      try { await this.closeActive(); }
      catch (error) { this.publish({ issue: `The previous media closed with an error. ${this.describe(error)}` }); }
      return !this.active;
    }, media => {
      const info = media.info();
      const size = Number(info.file.size);
      if (!Number.isSafeInteger(size) || size <= 0) throw mediaError("Media size exceeds browser indexing limits", "Unsupported");
      const session = media.media();
      try {
        this.attach(session, { file: null, name: info.displayName, size, mediaType: info.file.mediaType },
          info.itemId, selection.mount, { selection, media }, false);
      } catch (error) { releaseReference(session); throw error; }
    }));
  }

  /** Capture synchronously while this exact Original is live; drain never queues behind its consumer. */
  captureLibraryOriginal<T>(selection: LibrarySelection,
    capture: (original: TroveLibraryMedia, drain: () => Promise<void>) => T): T | null {
    const attachment = this.active;
    if (attachment?.library?.selection !== selection || !this.selections.isCurrent(selection)
      || attachment.retiring || this.stopped || this.view.busy
      || this.view.route !== "image" || this.view.libraryInfo?.representation.tag !== "Original") return null;
    let drain: Promise<void> | null = null;
    return capture(attachment.library.media, () => drain ??= this.closeActive(attachment));
  }

  private attach(session: TroveMediaSession, source: SourcePresentation, id: string, mount: HTMLElement,
    library: Attachment["library"], videoHint: boolean): Attachment {
    const attachment: Attachment = {
      session, source, library, surface: null, image: null, comic: null, states: session.states(), requests: null,
      statePump: Promise.resolve(), backendPump: Promise.resolve(), dispatch: Promise.resolve(),
      retiring: false, cancellingStreams: false, streamErrors: new CloseErrors(), backendStreamError: null,
      backendStreamReported: false, closing: null,
    };
    this.active = attachment;
    this.lastClose = null;
    this.lastSource = source;
    this.publish({ state: session.snapshot(), image: null, comic: null, route: "source", selectedId: id,
      libraryInfo: library?.media.info() ?? null });
    attachment.statePump = this.consumeStates(attachment);
    attachment.dispatch = this.dispatch(attachment, videoHint, mount);
    return attachment;
  }

  private async dispatch(attachment: Attachment, videoHint: boolean, mount: HTMLElement): Promise<void> {
    const { session } = attachment;
    try {
      const extension = attachment.source.name.split(".").pop()?.toLowerCase() ?? "";
      const formats: Record<string, ComicFormat> = { cbz: "Zip", zip: "Zip", cbr: "Rar", rar: "Rar", "7z": "SevenZip", cb7: "SevenZip" };
      const format = formats[extension];
      const classifiedImage = format ? false : await this.api!.isImageSource(session);
      if (attachment.retiring || this.active !== attachment) return;
      if (attachment.library && !this.selections.isCurrent(attachment.library.selection)) {
        void this.enqueue(() => this.closeActive(attachment));
        return;
      }
      if (format) {
        this.publish({ route: "comic" });
        attachment.comic = new BrowserComicReader(this.api!, session, format, mount,
          comic => { if (this.active === attachment) this.publish({ comic }); },
          error => { if (this.active === attachment) this.publish({ issue: this.describe(error) }); });
      } else if (classifiedImage || isImageExtension(extension)) {
        this.publish({ route: "image" });
        attachment.image = new BrowserImageView(this.api!, session, mount,
          image => { if (this.active === attachment) this.publish({ image }); },
          error => { if (this.active === attachment) this.publish({ issue: this.describe(error) }); }, { evidence: true });
      } else if (videoHint || ["mp4", "m4v", "mov", "webm", "mkv", "avi", "mpeg", "mpg", "ts", "m2ts", "ogv"].includes(extension)
        || attachment.source.file?.type.startsWith("video/") || attachment.source.mediaType?.startsWith("video/")) {
        this.publish({ route: "video" });
        attachment.surface = new HtmlSurface(this.api!, session, attachment.source, mount);
        attachment.requests = session.attachBackend();
        attachment.backendPump = this.consumeBackend(attachment);
      } else {
        this.publish({ issue: "No preview is available for this source. Choose a supported image, comic archive, or video." });
      }
    } catch (error) {
      if (attachment.retiring && error instanceof this.api!.MediaError
        && ["Cancelled", "Stale", "Closed"].includes(error.variant)) return;
      attachment.streamErrors.add(error);
      if (this.active === attachment) this.publish({ issue: this.describe(error) });
    }
  }

  private async consumeStates(attachment: Attachment): Promise<void> {
    try {
      for await (const state of attachment.states) {
        if (this.active === attachment) this.publish({ state });
      }
    } catch (error) {
      await this.streamFailed(attachment, error, false);
    }
  }

  private async consumeBackend(attachment: Attachment): Promise<void> {
    try {
      for await (const request of attachment.requests!) {
        await attachment.surface!.apply(request);
        if (request.target.intent === "Closed") return;
      }
    } catch (error) {
      await this.streamFailed(attachment, error, true);
    }
  }

  private async streamFailed(attachment: Attachment, error: unknown, backend: boolean): Promise<void> {
    // Cancelling an in-flight next() rejects with the runtime's typed signal.
    // Suppress it only after this attachment explicitly cancels its streams.
    if (attachment.cancellingStreams && this.api && error instanceof UniffiError
      && error.errorName === "UniffiCancelled") return;
    if (backend) attachment.backendStreamError = error;
    else attachment.streamErrors.add(error);
    if (this.active !== attachment) return;
    if (backend && !attachment.cancellingStreams) {
      // A failed backend pump cannot consume the Close request. Release its
      // surface and acknowledge failure even if session.close() is already waiting.
      try {
        if (attachment.session.snapshot().closeResult === null) {
          const request = attachment.session.command({ tag: "Close" });
          const workerError = mediaError("Browser backend stream failed", "Worker");
          const closed = await attachment.surface!.closeBackend(request, workerError);
          attachment.backendStreamReported = closed.result.firstError === workerError;
        }
      } catch (closeError) { attachment.streamErrors.add(closeError); }
    }
    if (attachment.retiring) return;
    // A replacement may already be queued. Keep the close bound to the source
    // of this failure, never whichever attachment is active when the queue runs.
    void this.enqueue(() => this.closeActive(attachment));
    this.publish({ issue: this.describe(error) });
  }

  command(command: MediaCommand): void {
    try { if (this.active?.surface) this.active.session.command(command); }
    catch (error) { this.publish({ issue: this.describe(error) }); }
  }

  imageView(view: ImageViewport): void { this.active?.image?.setView(view); }
  animate(enabled: boolean): void { this.active?.image?.animate(enabled); }
  comicLayout(mode: ComicMode, direction: ComicDirection): void { this.active?.comic?.layout(mode, direction); }
  comicTurn(turn: ComicTurn): void { this.active?.comic?.turn(turn); }
  comicPage(rank: number): void { this.active?.comic?.goTo(rank); }
  comicIndex(start: number): void { this.active?.comic?.index(start); }

  close(): Promise<void> {
    this.selections.clear();
    return this.enqueue(() => this.closeActive());
  }

  private async closeActive(attachment: Attachment | null = this.active): Promise<void> {
    if (attachment && this.active !== attachment && !attachment.closing) return;
    const result = attachment ? await (attachment.closing ??= this.drainAttachment(attachment)) : this.lastClose;
    if (result) {
      // Retain the full receipt before the existing UI's scalar projection.
      this.lastClose = result;
      if (result.firstError !== null) throw result.firstError;
      if (!result.complete) throw new Error("Media close is incomplete");
    }
  }

  private async drainAttachment(attachment: Attachment): Promise<SourceCloseResult> {
    attachment.retiring = true;
    const host = new CloseErrors<unknown>();
    let media: MediaCloseResult | null = null;
    let backend: BackendCloseResult | null = null;
    let libraryObservationError: unknown = null;
    const receipt = (complete: boolean): SourceCloseResult => {
      host.merge(attachment.streamErrors);
      const errors = new CloseErrors<unknown>();
      if (media) errors.merge(media);
      else if (backend) errors.merge(backend.result);
      // The recovery Closed carries the Worker projection of this same pump
      // failure. Keep its raw cause separately instead of counting it twice.
      if (!attachment.backendStreamReported && attachment.backendStreamError !== null) host.add(attachment.backendStreamError);
      errors.merge(host);
      return { ...errors.snapshot(), media, backend, host: host.snapshot(), backendStreamError: attachment.backendStreamError,
        libraryObservationError, complete };
    };
    try {
      // A classifier may be waiting on a real Range read. Cancel it before
      // awaiting dispatch; never serialize Close behind a blocked opening read.
      if (!attachment.surface && !attachment.image && !attachment.comic) {
        try { attachment.session.command({ tag: "Close" }); } catch (error) { host.add(error); }
      }
      await attachment.dispatch;
      // Source-only image/page resources must drain before the parent media.
      if (attachment.image) {
        try { await attachment.image.close(); } catch (error) { host.add(error); }
      }
      if (attachment.comic) {
        try { await attachment.comic.close(); } catch (error) { host.add(error); }
      }
      if (attachment.surface) {
        if (!attachment.surface.backendCloseResult()) attachment.session.command({ tag: "Close" });
        await attachment.backendPump;
        backend = attachment.surface.backendCloseResult();
        if (!backend?.acknowledged) {
          host.add(backend?.acknowledgementError ?? new Error("Browser backend close was not acknowledged"));
          // Keep this owner and its streams. No Rust release is fabricated, and
          // no waiter is started behind an ACK that can no longer arrive.
          return receipt(false);
        }
      }
      media = await attachment.session.close();
    } catch (error) { host.add(error); return receipt(false); }
    let complete = true;
    try { if (this.active === attachment) this.publish({ state: attachment.session.snapshot() }); }
    catch (error) { host.add(error); complete = false; }
    attachment.cancellingStreams = true;
    const streams = await Promise.allSettled([
      Promise.resolve().then(() => attachment.states.cancel()),
      Promise.resolve().then(() => attachment.requests?.cancel()),
    ]);
    for (const result of streams) if (result.status === "rejected") { host.add(result.reason); complete = false; }
    const pumps = await Promise.allSettled([attachment.statePump, attachment.backendPump]);
    for (const result of pumps) if (result.status === "rejected") { host.add(result.reason); complete = false; }
    try { await attachment.library?.media.close(); } catch (error) {
      // LibraryMedia.close observes this same session and projects its first
      // error. Retain that observation without counting the media error twice.
      libraryObservationError = error;
      if (!(media.firstError !== null && error instanceof this.api!.LibraryError)) host.add(error);
    }
    if (complete) {
      attachment.source.file = null;
      attachment.source.videoSubtitles = [];
      for (const dispose of [() => releaseReference(attachment.session), () => attachment.library && releaseReference(attachment.library.media)]) {
        try { dispose(); } catch (error) { host.add(error); complete = false; }
      }
      if (complete && this.active === attachment) {
        this.active = null;
        if (attachment.library) this.publish({ libraryInfo: null });
      }
    }
    return receipt(complete);
  }

  async shutdown(): Promise<boolean> {
    this.stopped = true;
    await this.close();
    // Rejected terminal ACKs deliberately retain the session and its streams.
    return this.active === null;
  }

  /** Close just this Library's renderer; an ordinary file may already be active. */
  closeLibrary(library: TroveLibrary): Promise<void> {
    this.selections.clear(library);
    return this.enqueue(() => this.active?.library?.selection.library === library ? this.closeActive(this.active) : Promise.resolve());
  }

  private describe(error: unknown): string {
    if (this.api && error instanceof this.api.LibraryError) return `Library operation failed: ${error.variant}.`;
    const variant = this.api && (error instanceof this.api.MediaError || error instanceof this.api.ComicError) ? error.variant : null;
    const messages: Record<string, string> = {
      InvalidInput: "Use a nonempty file, or a same-server channel with an exact version and size (up to 8 MB).",
      SourceChanged: "The server’s media version changed. Open a channel for the new version.",
      Integrity: "The media server returned a response that did not match the selected version or byte range.",
      Busy: "The current media needs more resources than this viewer can retain. Close it and choose a smaller preview.",
      Unsupported: "This format or operation is unavailable in this viewer.",
      Encrypted: "Encrypted comic pages are not supported.",
      Format: "The comic archive structure is invalid.",
      NoPages: "This archive has no supported image entries.",
      PageBytes: "This comic page exceeds the encoded page limit.",
      SequentialBytes: "This archive exceeds the bounded sequential replay limit.",
      NativeInputBytes: "This archive exceeds the native input read limit.",
      IndexBytes: "The archive index exceeds the read limit.",
      Entries: "The archive contains too many entries.",
      Names: "The archive entry names exceed the index limit.",
      Io: "The media could not be read. Check the file or the connection to your media server.",
    };
    return messages[variant ?? ""] ?? "The media operation could not finish. Close the media and try again.";
  }

  // Used only by the separate contract build. This is the actual generated object.
  contractSession(): TroveMediaSession | null { return this.active?.session ?? null; }
  inspect() {
    const budget = this.view.state?.budget;
    const surface: ReturnType<HtmlSurface["resources"]> = this.active?.image?.resources()
      ?? this.active?.comic?.resources() ?? this.active?.surface?.resources() ?? { elements: 0, objectUrls: 0 };
    return {
      runtime: this.view.runtime, phase: this.view.state?.phase ?? null,
      generation: this.view.state?.generation.toString() ?? null,
      observedPositionUs: this.view.state?.observedPositionUs?.toString() ?? null,
      closeError: this.lastClose?.media?.firstError?.variant ?? this.view.state?.closeResult?.firstError?.variant
        ?? this.view.image?.closeError?.variant
        ?? (this.api && this.lastClose?.firstError instanceof this.api.MediaError ? this.lastClose.firstError.variant : null),
      closeResult: this.view.state?.closeResult ?? null,
      sourceCloseResult: this.lastClose,
      closeComplete: this.lastClose?.complete ?? false,
      budget: budget ? { compressed: budget.compressedBytes.toString(), decoded: budget.decodedBytes.toString(),
        inFlight: budget.inFlight, resources: budget.resources } : null,
      source: this.lastSource?.counters ? { ...this.lastSource.counters } : null,
      surface,
      route: this.view.route, image: this.view.image, comic: this.view.comic,
    };
  }
}
