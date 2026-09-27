import { ready } from "@trove/media-ui/bindings";
import type { Api, LibraryEntry, MediaCloseResult, MediaCommand, MediaState, TroveLibrary, TroveLibraryMedia, TroveMediaSession } from "@trove/media-ui/bindings";
import { createSource } from "./source.ts";
import type { SourcePresentation, SourceInput } from "./source.ts";
import { HtmlSurface } from "./surface.ts";
import type { ImageState, ImageViewport } from "./images/bindings.ts";
import { isImageExtension } from "./images/selection.ts";
import { BrowserImageView } from "./reader/image-view.ts";
import { BrowserComicReader } from "./reader/comic-reader.ts";
import type { ComicViewState } from "./reader/comic-reader.ts";
import type { ComicFormat, ComicMode, ComicDirection, ComicTurn } from "./reader/bindings.ts";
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
  previewPending: boolean;
  busy: boolean;
  issue: string | null;
}
interface Attachment {
  session: TroveMediaSession;
  source: SourcePresentation;
  libraryMedia: TroveLibraryMedia | null;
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
interface PreviewOperation {
  attachment: Attachment;
  original: TroveLibraryMedia;
  cancelled: boolean;
  drain: Promise<void> | null;
  errors: string[];
}

/** Owns browser lifetimes and mirrors Rust snapshots; it stores no playback state. */
export class WebMediaHost {
  private api: Api | null = null;
  private active: Attachment | null = null;
  private preview: PreviewOperation | null = null;
  private view: HostView = { runtime: "loading", state: null, image: null, comic: null, route: "source", selectedId: null,
    libraryInfo: null, previewPending: false, busy: false, issue: null };
  private listeners = new Set<() => void>();
  private lifecycle: Promise<void> = Promise.resolve();
  private lastSource: SourcePresentation | null = null;
  private lastClose: SourceCloseResult | null = null;
  private stopped = false;
  private boot = ready.then(value => {
    this.api = value.trove_ffi;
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
    this.cancelPreview();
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

  /** Takes ownership of a real Library selection, including unused late handles. */
  openLibrary(media: TroveLibraryMedia, mount: HTMLElement, isCurrent: () => boolean = () => true): Promise<void> {
    this.cancelPreview();
    return this.enqueue(async () => {
      await this.boot;
      if (this.api && !this.stopped && mount.isConnected && isCurrent()) {
        try { await this.closeActive(); }
        catch (error) { this.publish({ issue: `The previous media closed with an error. ${this.describe(error)}` }); }
        if (this.active) { try { await media.close(); } finally { media.dispose(); } return; }
      }
      await this.attachLibrary(media, mount, isCurrent);
    });
  }

  private async attachLibrary(media: TroveLibraryMedia, mount: HTMLElement,
    isCurrent: () => boolean = () => true, cleanupErrors?: string[]): Promise<Attachment | null> {
    let session: TroveMediaSession | null = null;
    let attached = false;
    let failure: unknown = null;
    try {
      await this.boot;
      if (!this.api || this.stopped || !mount.isConnected || !isCurrent()) return null;
      const info = media.info();
      const size = Number(info.file.size);
      if (!Number.isSafeInteger(size) || size <= 0) throw new this.api.MediaError("Media size exceeds browser indexing limits", "Unsupported");
      session = media.media();
      const attachment = this.attach(session, { file: null, name: info.displayName, size, mediaType: info.file.mediaType }, info.itemId, mount, media, false);
      attached = true;
      return attachment;
    } catch (error) {
      failure = error;
      return null;
    } finally {
      if (!attached) {
        try { await media.close(); }
        catch (error) {
          if (failure) cleanupErrors?.push(this.describe(error));
          else failure = error;
        }
        finally { session?.dispose(); media.dispose(); }
      }
      if (failure) throw failure;
    }
  }

  /** Reopen the captured original row only after the current renderer has drained. */
  openLibraryOriginal(library: TroveLibrary, entry: LibraryEntry, mount: HTMLElement, isCurrent: () => boolean): Promise<void> {
    const file = entry.file;
    if (!file) return Promise.resolve();
    return this.enqueue(async () => {
      if (this.stopped || !mount.isConnected || !isCurrent()) return;
      await this.closeActive();
      if (this.stopped || !mount.isConnected || !isCurrent()) return;
      const original = await library.openItem(entry.itemId, file.hash, file.size);
      await this.attachLibrary(original, mount, isCurrent);
    });
  }

  previewLibrary(library: TroveLibrary, mount: HTMLElement, isCurrent: () => boolean): Promise<void> {
    const attachment = this.active;
    const original = attachment?.libraryMedia;
    if (!attachment || !original || attachment.retiring || this.stopped || this.view.busy || this.preview
      || this.view.route !== "image" || this.view.libraryInfo?.representation.tag !== "Original") return Promise.resolve();
    const operation: PreviewOperation = { attachment, original, cancelled: false, drain: null, errors: [] };
    this.preview = operation;
    this.publish({ previewPending: true });
    return this.enqueue(async () => {
      try {
        if (operation.cancelled || this.stopped || this.active !== attachment || !mount.isConnected || !isCurrent()) {
          if (operation.cancelled) { this.drainPreview(operation); await operation.drain; }
          return;
        }
        await this.replaceWithPreview(operation, library, mount, isCurrent);
      } catch (error) {
        operation.errors.unshift(this.describe(error));
      } finally {
        if (operation.errors.length) this.publish({ issue: operation.errors.join(" ") });
        if (this.preview === operation) { this.preview = null; this.publish({ previewPending: false }); }
      }
    });
  }

  /** Capture synchronously while this exact Original is live; drain never queues behind its consumer. */
  captureLibraryOriginal<T>(capture: (original: TroveLibraryMedia, drain: () => Promise<void>) => T): T | null {
    const attachment = this.active;
    const original = attachment?.libraryMedia;
    if (!attachment || !original || attachment.retiring || this.stopped || this.view.busy || this.preview
      || this.view.route !== "image" || this.view.libraryInfo?.representation.tag !== "Original") return null;
    let drain: Promise<void> | null = null;
    return capture(original, () => drain ??= this.closeActive(attachment));
  }

  private cancelPreview(): void {
    const operation = this.preview;
    if (!operation) return;
    operation.cancelled = true;
    try {
      // closeActive disposes its wrapper; once drain starts, close is already signalled.
      if (!operation.attachment.retiring) operation.original.beginClose();
      if (this.active !== operation.attachment) this.active?.libraryMedia?.beginClose();
    } catch (error) { operation.errors.push(this.describe(error)); }
  }

  private drainPreview(operation: PreviewOperation): void {
    // Never queue this behind the preview future that needs these renderer leases.
    operation.drain ??= this.closeActive(operation.attachment).catch(error => { operation.errors.push(this.describe(error)); });
  }

  private async replaceWithPreview(operation: PreviewOperation, library: TroveLibrary, mount: HTMLElement,
    isCurrent: () => boolean): Promise<void> {
    // Keep a separate handle to the same Media: closeActive disposes the attachment's handle.
    const observed = operation.original.media();
    let states: ReturnType<TroveMediaSession["states"]> | null = null;
    let observer = Promise.resolve();
    let stoppingObserver = false;
    let preview: TroveLibraryMedia | null = null;
    let failure: unknown = null;
    try {
      states = observed.states();
      const updates = states;
      observer = (async () => {
        try {
          for await (const state of updates) {
            if (state.phase === "Closing" || state.phase === "Closed") { this.drainPreview(operation); return; }
          }
          if (!stoppingObserver) {
            operation.errors.push("Original media state stream ended before Closing/Closed.");
            this.cancelPreview();
            this.drainPreview(operation);
          }
        } catch (error) {
          if (stoppingObserver && this.api && error instanceof this.api.UniffiError && error.errorName === "UniffiCancelled") return;
          operation.errors.push(this.describe(error));
          this.cancelPreview();
          this.drainPreview(operation);
        }
      })();
      try { preview = await library.previewImage(operation.original); }
      catch (error) { failure = error; }
      const phase = observed.snapshot().phase;
      if (phase === "Closing" || phase === "Closed") this.drainPreview(operation);
    } catch (error) { failure ??= error; }
    finally {
      stoppingObserver = true;
      try { await states?.cancel(); }
      catch (error) {
        operation.errors.push(this.describe(error));
        this.cancelPreview();
        this.drainPreview(operation);
      }
      await observer;
      await operation.drain;
      try { observed.dispose(); } catch (error) { operation.errors.push(this.describe(error)); }
    }
    const canAttach = () => !operation.cancelled && !this.stopped && mount.isConnected && isCurrent();
    if (preview) {
      if (!failure && !operation.errors.length && canAttach()) {
        try {
          const attachment = await this.attachLibrary(preview, mount, canAttach, operation.errors);
          if (attachment) {
            await attachment.dispatch;
            if (!canAttach()) await this.closeActive(attachment);
          }
        } catch (error) { failure ??= error; }
      } else {
        try { await preview.close(); }
        catch (error) { operation.errors.push(this.describe(error)); }
        finally { try { preview.dispose(); } catch (error) { operation.errors.push(this.describe(error)); } }
      }
    }
    // Early request failure leaves the original renderer alive. A drained source is
    // reopened only by the explicit original action, never by an implicit fallback.
    if (failure) operation.errors.unshift(this.describe(failure));
  }

  private attach(session: TroveMediaSession, source: SourcePresentation, id: string, mount: HTMLElement,
    libraryMedia: TroveLibraryMedia | null, videoHint: boolean): Attachment {
    const attachment: Attachment = {
      session, source, libraryMedia, surface: null, image: null, comic: null, states: session.states(), requests: null,
      statePump: Promise.resolve(), backendPump: Promise.resolve(), dispatch: Promise.resolve(),
      retiring: false, cancellingStreams: false, streamErrors: new CloseErrors(), backendStreamError: null,
      backendStreamReported: false, closing: null,
    };
    this.active = attachment;
    this.lastClose = null;
    this.lastSource = source;
    this.publish({ state: session.snapshot(), image: null, comic: null, route: "source", selectedId: id,
      libraryInfo: libraryMedia?.info() ?? null });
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
        && ["Cancelled", "Stale", "Closed"].includes(error.variant ?? "")) return;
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
    if (attachment.cancellingStreams && this.api && error instanceof this.api.UniffiError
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
          const workerError = new this.api!.MediaError("Browser backend stream failed", "Worker");
          const closed = await attachment.surface!.closeBackend(request, workerError);
          attachment.backendStreamReported = closed.result.firstError === workerError;
        }
      } catch (closeError) { attachment.streamErrors.add(closeError); }
    }
    if (attachment.retiring) return;
    const preview = this.preview;
    if (preview?.attachment === attachment) {
      this.cancelPreview();
      this.drainPreview(preview);
      return;
    }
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
    this.cancelPreview();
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
    try { await attachment.libraryMedia?.close(); } catch (error) {
      // LibraryMedia.close observes this same session and projects its first
      // error. Retain that observation without counting the media error twice.
      libraryObservationError = error;
      if (!(media.firstError !== null && error instanceof this.api!.LibraryError)) host.add(error);
    }
    if (complete) {
      attachment.source.file = null;
      attachment.source.videoSubtitles = [];
      for (const dispose of [() => attachment.session.dispose(), () => attachment.libraryMedia?.dispose()]) {
        try { dispose(); } catch (error) { host.add(error); complete = false; }
      }
      if (complete && this.active === attachment) this.active = null;
    }
    return receipt(complete);
  }

  shutdown(): Promise<void> {
    this.stopped = true;
    return this.close();
  }

  /** Close just this Library's renderer; an ordinary file may already be active. */
  closeLibrary(): Promise<void> {
    this.cancelPreview();
    return this.enqueue(() => this.active?.libraryMedia ? this.closeActive(this.active) : Promise.resolve());
  }

  private describe(error: unknown): string {
    if (this.api && error instanceof this.api.LibraryError) return `Library operation failed: ${error.variant ?? error.errorName}.`;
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
