import { ready } from "@trove/media-ui/bindings";
import type { Api, MediaCommand, MediaState, TroveMediaSession } from "@trove/media-ui/bindings";
import { createSource } from "./source.ts";
import type { PlatformSource, SourceInput } from "./source.ts";
import { HtmlSurface } from "./surface.ts";
import type { ImageState, ImageViewport } from "./images/bindings.ts";
import { BrowserImageView } from "./reader/image-view.ts";
import { BrowserComicReader } from "./reader/comic-reader.ts";
import type { ComicViewState } from "./reader/comic-reader.ts";
import type { ComicFormat, ComicMode, ComicDirection, ComicTurn } from "./reader/bindings.ts";

interface HostView {
  runtime: "loading" | "ready" | "unavailable";
  state: MediaState | null;
  image: ImageState | null;
  comic: ComicViewState | null;
  route: "source" | "image" | "comic" | "video";
  selectedId: string | null;
  busy: boolean;
  issue: string | null;
}
interface Attachment {
  session: TroveMediaSession;
  source: PlatformSource;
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
  streamFailure: unknown;
}

/** Owns browser lifetimes and mirrors Rust snapshots; it stores no playback state. */
export class WebMediaHost {
  private api: Api | null = null;
  private active: Attachment | null = null;
  private view: HostView = { runtime: "loading", state: null, image: null, comic: null, route: "source", selectedId: null, busy: false, issue: null };
  private listeners = new Set<() => void>();
  private lifecycle: Promise<void> = Promise.resolve();
  private lastSource: PlatformSource | null = null;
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
    return this.enqueue(async () => {
      await this.boot;
      if (!this.api || this.stopped) return;
      try { await this.closeActive(); }
      catch (error) { this.publish({ issue: `The previous media closed with an error. ${this.describe(error)}` }); }
      const source = createSource(this.api, input);
      let session: TroveMediaSession;
      try { session = this.api.TroveMediaSession.openSource(source.callback); }
      catch (error) { await source.callback.close(); throw error; }
      source.bindSession?.(session);
      const attachment: Attachment = {
        session, source, surface: null, image: null, comic: null, states: session.states(), requests: null,
        statePump: Promise.resolve(), backendPump: Promise.resolve(), dispatch: Promise.resolve(),
        retiring: false, cancellingStreams: false, streamFailure: null,
      };
      this.active = attachment;
      this.lastSource = source;
      this.publish({ state: session.snapshot(), image: null, comic: null, route: "source", selectedId: id });
      attachment.statePump = this.consumeStates(attachment);
      attachment.dispatch = this.dispatch(attachment, input, mount);
    });
  }

  private async dispatch(attachment: Attachment, input: SourceInput, mount: HTMLElement): Promise<void> {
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
      } else if (classifiedImage || ["png", "jpg", "jpeg", "gif", "tif", "tiff"].includes(extension)) {
        this.publish({ route: "image" });
        attachment.image = new BrowserImageView(this.api!, session, mount,
          image => { if (this.active === attachment) this.publish({ image }); },
          error => { if (this.active === attachment) this.publish({ issue: this.describe(error) }); }, { evidence: true });
      } else if ("videoChannel" in input || ["mp4", "m4v", "mov", "webm", "mkv", "avi", "mpeg", "mpg", "ts", "m2ts", "ogv"].includes(extension)
        || attachment.source.file?.type.startsWith("video/")) {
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
      attachment.streamFailure ??= error;
      if (this.active === attachment) this.publish({ issue: this.describe(error) });
    }
  }

  private async consumeStates(attachment: Attachment): Promise<void> {
    try {
      for await (const state of attachment.states) {
        if (this.active === attachment) this.publish({ state });
      }
    } catch (error) {
      this.streamFailed(attachment, error, false);
    }
  }

  private async consumeBackend(attachment: Attachment): Promise<void> {
    try {
      for await (const request of attachment.requests!) await attachment.surface!.apply(request);
    } catch (error) {
      this.streamFailed(attachment, error, true);
    }
  }

  private streamFailed(attachment: Attachment, error: unknown, backend: boolean): void {
    // Cancelling an in-flight next() rejects with the runtime's typed signal.
    // Suppress it only after this attachment explicitly cancels its streams.
    if (attachment.cancellingStreams && this.api && error instanceof this.api.UniffiError
      && error.errorName === "UniffiCancelled") return;
    attachment.streamFailure ??= error;
    if (this.active !== attachment) return;
    if (backend && !attachment.cancellingStreams) {
      // A failed backend pump cannot consume the Close request. Release its
      // surface and acknowledge failure even if session.close() is already waiting.
      try {
        if (attachment.session.snapshot().closeResult === null) {
          const request = attachment.session.command({ tag: "Close" });
          const workerError = new this.api!.MediaError("Browser backend stream failed", "Worker");
          void attachment.surface!.closeSurface().catch(closeError => {
            attachment.streamFailure ??= closeError;
          }).then(() => {
            try { attachment.session.reportBackend({ sequence: request.sequence, generation: request.generation,
              event: { tag: "Closed", error: workerError } }); }
            catch (closeError) { attachment.streamFailure ??= closeError; }
          });
        }
      } catch (closeError) { attachment.streamFailure ??= closeError; }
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

  close(): Promise<void> { return this.enqueue(() => this.closeActive()); }

  private async closeActive(attachment: Attachment | null = this.active): Promise<void> {
    if (!attachment || this.active !== attachment) return;
    attachment.retiring = true;
    let failure: unknown = null;
    try {
      // A classifier may be waiting on a real Range read. Cancel it before
      // awaiting dispatch; never serialize Close behind a blocked opening read.
      if (!attachment.surface && !attachment.image && !attachment.comic) {
        try { attachment.session.command({ tag: "Close" }); } catch (error) { failure ??= error; }
      }
      await attachment.dispatch;
      // Source-only image/page resources must drain before the parent media.
      if (attachment.image) {
        try { await attachment.image.close(); } catch (error) { failure ??= error; }
      }
      if (attachment.comic) {
        try { await attachment.comic.close(); } catch (error) { failure ??= error; }
      }
      // Video retains its pump until Rust receives real Closed acknowledgement.
      await attachment.session.close();
    } catch (error) { failure ??= error; }
    finally {
      if (this.active === attachment) this.publish({ state: attachment.session.snapshot() });
      attachment.cancellingStreams = true;
      const streams = await Promise.allSettled([attachment.states.cancel(), attachment.requests?.cancel()]);
      await Promise.all([attachment.statePump, attachment.backendPump]);
      try { await attachment.surface?.closeSurface(); } catch (error) { failure ??= error; }
      attachment.source.file = null;
      attachment.source.videoSubtitles = [];
      attachment.session.dispose();
      if (this.active === attachment) this.active = null;
      for (const result of streams) if (result.status === "rejected" && !failure) failure = result.reason;
      failure ??= attachment.streamFailure;
    }
    if (failure) throw failure;
  }

  shutdown(): Promise<void> {
    this.stopped = true;
    return this.close();
  }

  private describe(error: unknown): string {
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
      closeError: this.view.image?.closeError?.variant ?? this.view.state?.closeResult?.error?.variant ?? null,
      closeComplete: this.view.state?.closeResult !== null && this.view.state?.closeResult !== undefined,
      budget: budget ? { compressed: budget.compressedBytes.toString(), decoded: budget.decodedBytes.toString(),
        inFlight: budget.inFlight, resources: budget.resources } : null,
      source: this.lastSource ? { ...this.lastSource.counters } : null,
      surface,
      route: this.view.route, image: this.view.image, comic: this.view.comic,
    };
  }
}
