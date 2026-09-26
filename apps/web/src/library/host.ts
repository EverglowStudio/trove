import { ready } from "@trove/media-ui/bindings";
import type { Api, ImageViewport, LibraryCloseReport, LibraryImageCloseReport, LibraryEntry, LibraryView, TroveLibrary } from "@trove/media-ui/bindings";
import type { WebMediaHost } from "../host.ts";
import type { LibraryBootstrap } from "./bootstrap.ts";
import { createLibraryRangeIo } from "./range-io.ts";
import { WebLibraryImage } from "./image.ts";
import { WebLibraryThumbnails } from "./thumbnails.ts";
import { WebLibraryVideo } from "./video.ts";

interface LibraryHostView {
  snapshot: LibraryView | null;
  configured: boolean;
  opening: boolean;
  issue: string | null;
  closeReport: LibraryCloseReport | null;
  image: ReturnType<WebLibraryImage["inspect"]> | null;
  thumbnails: ReturnType<WebLibraryThumbnails["inspect"]> | null;
  video: ReturnType<WebLibraryVideo["inspect"]> | null;
}
interface Connection {
  library: TroveLibrary;
  range: ReturnType<typeof createLibraryRangeIo>;
  states: ReturnType<TroveLibrary["states"]>;
  pump: Promise<void>;
  cancellingStates: boolean;
  thumbnails: WebLibraryThumbnails;
}
interface OriginalSelection {
  connection: Connection;
  entry: LibraryEntry;
  mount: HTMLElement;
}

/** Owns browser handles; directory pages, versions, and close facts stay in Rust. */
export class WebLibraryHost {
  private api: Api | null = null;
  private connection: Connection | null = null;
  private selection: OriginalSelection | null = null;
  private image: WebLibraryImage | null = null;
  private video: WebLibraryVideo | null = null;
  private lastVideo: ReturnType<WebLibraryVideo["inspect"]> | null = null;
  private lastImage: ReturnType<WebLibraryImage["inspect"]> | null = null;
  private captureFailure: { firstError: unknown; closeReport: LibraryImageCloseReport | null; cleanupErrors: unknown[] } | null = null;
  private opening: Promise<void> | null = null;
  private closing: Promise<LibraryCloseReport | null> | null = null;
  private retiring = false;
  private stopped = false;
  private pending = new Set<Promise<void>>();
  private listeners = new Set<() => void>();
  private lastRange: ReturnType<typeof createLibraryRangeIo> | null = null;
  private view: LibraryHostView;

  constructor(private readonly media: WebMediaHost, private readonly bootstrap: LibraryBootstrap | null) {
    this.view = { snapshot: null, configured: bootstrap !== null, opening: false, issue: null, closeReport: null, image: null, thumbnails: null, video: null };
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };
  getSnapshot = (): LibraryHostView => this.view;
  private publish(patch: Partial<LibraryHostView>): void {
    this.view = { ...this.view, ...patch };
    for (const listener of this.listeners) listener();
  }

  open(): Promise<void> {
    if (this.opening) return this.opening;
    if (this.connection || this.stopped || !this.bootstrap || this.retiring) return Promise.resolve();
    this.closing = null;
    this.publish({ opening: true, issue: null, closeReport: null });
    this.opening = this.connect().finally(() => { this.opening = null; this.publish({ opening: false }); });
    return this.opening;
  }

  private async connect(): Promise<void> {
    let range: ReturnType<typeof createLibraryRangeIo> | null = null;
    let library: TroveLibrary | null = null;
    let thumbnailOwner: WebLibraryThumbnails | null = null;
    try {
      this.api = (await ready).trove_ffi;
      if (this.retiring || this.stopped) return;
      range = createLibraryRangeIo(this.api);
      this.lastRange = range;
      const { workspaceId, url, token } = this.bootstrap!;
      const owned = new URL(url).protocol === "http:"
        ? await this.api.TroveLibrary.openLoopback(workspaceId, url, token, range.io)
        : await this.api.TroveLibrary.openPeer(workspaceId, url, token, range.io);
      library = owned;
      const thumbnails = new WebLibraryThumbnails(this.api, owned, () => {
        if (this.connection?.library === owned) this.publish({ thumbnails: thumbnails.inspect() });
      });
      thumbnailOwner = thumbnails;
      const connection: Connection = {
        library: owned, range, states: owned.states(), pump: Promise.resolve(), cancellingStates: false, thumbnails,
      };
      this.connection = connection;
      this.publish({ snapshot: owned.snapshot(), thumbnails: thumbnails.inspect() });
      connection.pump = this.consume(connection);
      // Close may have arrived during the real authenticated constructor.
      if (this.retiring || this.stopped) owned.beginClose();
    } catch (error) {
      this.publish({ issue: this.describe(error) });
      if (library) {
        library.beginClose();
        await thumbnailOwner?.close();
        try { this.publish({ closeReport: await library.close() }); }
        finally { library.dispose(); }
      }
      // A failed Client constructor may precede Rust ownership of the callback.
      try { await range?.io.close(); } catch { this.publish({ issue: "Library I/O cleanup failed." }); }
    }
  }

  private async consume(connection: Connection): Promise<void> {
    try {
      for await (const snapshot of connection.states) {
        if (this.connection === connection) {
          // Yielded/Closing releases browser leases while a foreground future
          // is still pending. Never await that future in this stream pump.
          connection.thumbnails.receive();
          this.publish({ snapshot });
          // Rust can also initiate shutdown after a connection/watch failure.
          // Its media drain still needs the browser to release renderer leases.
          if ((snapshot.closing || snapshot.closed) && !this.retiring) void this.close();
        }
      }
    } catch (error) {
      if (connection.cancellingStates && this.api && error instanceof this.api.UniffiError && error.errorName === "UniffiCancelled") return;
      this.publish({ issue: this.describe(error) });
      // The owned close does not await this observer before starting shutdown.
      void this.close();
    }
  }

  private run(operation: (connection: Connection) => Promise<void>): Promise<void> {
    const connection = this.connection;
    if (!connection || this.retiring || this.stopped) return Promise.resolve();
    this.publish({ issue: null });
    const work = operation(connection).catch(error => { this.publish({ issue: this.describe(error) }); });
    this.pending.add(work);
    void work.finally(() => this.pending.delete(work));
    return work;
  }

  private navigate(operation: (library: TroveLibrary) => Promise<void>): Promise<void> {
    const drain = Promise.all([this.closeImage(), this.closeVideo()]);
    return this.run(async ({ library, thumbnails }) => {
      const thumbnailsDrain = thumbnails.beginNavigation();
      try { await operation(library); }
      finally { await Promise.all([drain, thumbnailsDrain]); thumbnails.endNavigation(); }
    });
  }
  showDirectory(parent: string | null): Promise<void> { return this.navigate(library => library.showDirectory(parent)); }
  nextPage(): Promise<void> { return this.navigate(library => library.nextPage()); }
  refresh(): Promise<void> { return this.navigate(library => library.refresh()); }
  mountThumbnail(itemId: string, entryId: string | null, node: HTMLElement): () => void {
    return this.connection?.thumbnails.mount({ itemId, entryId }, node) ?? (() => {});
  }
  thumbnailVisibility(): void { this.connection?.thumbnails.measureSoon(); }
  retryThumbnails(): void { this.connection?.thumbnails.retry(); }

  openItem(entry: LibraryEntry, mount: HTMLElement): Promise<void> {
    if (!entry.file) return Promise.resolve();
    const { hash, size } = entry.file;
    return this.run(async connection => {
      await Promise.all([this.closeImage(), this.closeVideo()]);
      const media = await connection.library.openItem(entry.itemId, hash, size);
      if (this.retiring || this.stopped || this.connection !== connection || !mount.isConnected) {
        try { await media.close(); } finally { media.dispose(); }
        return;
      }
      const selection = { connection, entry, mount };
      this.selection = selection;
      await this.media.openLibrary(media, mount, () => this.selectionIsCurrent(selection));
    });
  }

  inspectVideo(entry: LibraryEntry, mount: HTMLElement): Promise<void> {
    if (!entry.file || this.video) return Promise.resolve();
    const connection = this.connection;
    if (!connection || this.retiring || this.stopped) return Promise.resolve();
    const owner = new WebLibraryVideo(connection.library, entry, () => {
      if (this.video === owner) this.publish({ video: owner.inspect() });
    });
    // Register before the first await, so navigation and Close own even a late Open result.
    this.video = owner;
    this.lastVideo = null;
    this.selection = null;
    this.publish({ video: owner.inspect() });
    return this.run(async () => {
      await this.closeImage();
      await this.media.closeLibrary();
      if (owner.retiring || this.retiring || this.stopped || this.connection !== connection || !mount.isConnected) {
        await owner.close();
        return;
      }
      await owner.start();
    });
  }

  selectVideoTrack(index: number, enabled: boolean): void { this.video?.select(index, enabled); }

  createMp4(mount: HTMLElement): Promise<void> {
    const owner = this.video;
    if (!owner) return Promise.resolve();
    return this.run(async connection => {
      await owner.create(output => {
        const selection = { connection, entry: owner.entry, mount };
        this.selection = selection;
        return this.media.openLibrary(output, mount, () => !owner.retiring && this.selectionIsCurrent(selection));
      });
      if (owner.inspect().phase === "Opened") await this.closeVideo();
    });
  }

  async closeVideo(): Promise<void> {
    const owner = this.video;
    if (!owner) return;
    await owner.close();
    if (this.video === owner) {
      this.lastVideo = owner.inspect();
      this.video = null;
      const error = this.lastVideo.issue ?? this.lastVideo.cleanupErrors[0];
      this.publish({ video: null, ...(error ? { issue: this.describe(error) } : {}) });
    }
  }

  private selectionIsCurrent(selection: OriginalSelection): boolean {
    if (this.retiring || this.stopped || this.selection !== selection || this.connection !== selection.connection
      || !selection.mount.isConnected) return false;
    const snapshot = selection.connection.library.snapshot();
    return !snapshot.closing && !snapshot.closed;
  }

  private originalSelection(): OriginalSelection | null {
    const selection = this.selection;
    const info = this.media.getSnapshot().libraryInfo;
    if (!selection || !info || !this.selectionIsCurrent(selection) || info.itemId !== selection.entry.itemId
      || info.entryId !== selection.entry.entryId || !selection.entry.file) return null;
    const { representation } = info;
    const matches = representation.tag === "Original"
      ? info.file.hash === selection.entry.file.hash && info.file.size === selection.entry.file.size
      : representation.tag === "Preview" && representation.original.tag === "Cas"
        && representation.original.hash === selection.entry.file.hash;
    return matches ? selection : null;
  }

  canOpenOriginal(): boolean {
    if (this.image) return this.selection !== null && this.selectionIsCurrent(this.selection) && !this.retiring;
    const media = this.media.getSnapshot();
    const image = media.route === "image" || media.libraryInfo?.file.mediaType.startsWith("image/");
    return !media.busy && Boolean(image) && !this.view.snapshot?.loading && this.originalSelection() !== null;
  }

  canPreview(): boolean {
    if (this.image) {
      const view = this.image.inspect();
      return !view.retiring && view.snapshot.phase === "Selected" && view.pending === 0 && !view.snapshot.sourceValidationPending;
    }
    const media = this.media.getSnapshot();
    return this.canOpenOriginal() && media.route === "image" && media.libraryInfo?.representation.tag === "Original"
      && media.state !== null && media.state.phase !== "Closing" && media.state.phase !== "Closed";
  }

  previewImage(): Promise<void> {
    if (!this.canPreview()) return Promise.resolve();
    if (this.image) return this.image.prepare();
    const selection = this.originalSelection()!;
    let owner: WebLibraryImage | null = null;
    try {
      owner = this.media.captureLibraryOriginal((original, drain) => {
        // This synchronous capture precedes any await or Original close.
        const image = selection.connection.library.selectImage(original);
        let observed: ReturnType<typeof original.media> | null = null;
        try {
          observed = original.media();
          return new WebLibraryImage(this.api!, image, observed, drain, selection.mount, () => {
            if (this.image === owner && owner) this.publish({ image: owner.inspect() });
          });
        } catch (error) {
          const failure: NonNullable<typeof this.captureFailure> = { firstError: error, closeReport: null, cleanupErrors: [] };
          this.captureFailure = failure;
          try { image.beginClose(); } catch (cleanup) { failure.cleanupErrors.push(cleanup); }
          const handle = observed;
          const cleanup = (async () => {
            try { await drain(); } catch (cleanup) { failure.cleanupErrors.push(cleanup); }
            try { failure.closeReport = await image.ownedCancelAndWait(); }
            catch (cleanup) { failure.cleanupErrors.push(cleanup); }
            for (const dispose of [() => handle?.dispose(), () => image.dispose()]) {
              try { dispose(); } catch (cleanup) { failure.cleanupErrors.push(cleanup); }
            }
            this.publish({ issue: this.describe(failure.firstError) });
          })();
          this.pending.add(cleanup);
          void cleanup.then(() => this.pending.delete(cleanup));
          throw error;
        }
      });
      if (!owner) return Promise.resolve();
      this.image = owner;
      this.lastImage = null;
      this.captureFailure = null;
      owner.start();
      this.publish({ image: owner.inspect() });
      const captured = owner;
      return this.run(() => captured.prepare());
    } catch (error) {
      this.publish({ issue: this.describe(error) });
      if (owner) void owner.close();
      return Promise.resolve();
    }
  }

  imageView(patch: Partial<Pick<ImageViewport, "zoom" | "centerX" | "centerY">>): void { this.image?.setDraft(patch); }
  imageZoom(factor: number): void { this.image?.zoomBy(factor); }
  imageDetail(): Promise<void> { return this.image?.detail() ?? Promise.resolve(); }

  private async closeImage(): Promise<void> {
    const image = this.image;
    if (!image) return;
    await image.close();
    if (this.image === image) {
      this.lastImage = image.inspect();
      this.image = null;
      const error = this.lastImage.closeReport?.firstError ?? this.lastImage.firstPlatformError ?? this.lastImage.cleanupErrors[0];
      this.publish({ image: null, ...(error ? { issue: this.describe(error) } : {}) });
    }
  }
  openOriginal(): Promise<void> {
    if (!this.canOpenOriginal()) return Promise.resolve();
    const selection = this.selection!;
    return this.run(async connection => {
      await this.closeImage();
      // Reopen the captured original row, never the derived output's file/version.
      await this.media.openLibraryOriginal(connection.library, selection.entry, selection.mount,
        () => this.selectionIsCurrent(selection));
    });
  }

  async closeMedia(): Promise<void> { await Promise.all([this.closeImage(), this.closeVideo()]); await this.media.close(); }

  close(): Promise<LibraryCloseReport | null> {
    if (this.closing) return this.closing;
    this.retiring = true;
    // Release renderer resources concurrently with Rust's owned drain.
    this.connection?.library.beginClose();
    void this.connection?.thumbnails.close();
    this.image?.beginClose();
    this.video?.beginClose();
    this.closing = this.finish();
    return this.closing;
  }

  private async finish(): Promise<LibraryCloseReport | null> {
    await this.opening;
    const connection = this.connection;
    if (!connection) { this.retiring = false; return this.view.closeReport; }
    connection.library.beginClose();
    try {
      await Promise.allSettled([connection.thumbnails.close(), this.closeImage().then(() => this.media.closeLibrary()), this.closeVideo(), ...this.pending]);
      // Covers a media attachment that was already queued when Close arrived.
      await this.media.closeLibrary();
      const report = await connection.library.close();
      this.publish({ snapshot: connection.library.snapshot(), closeReport: report });
      if (report.firstError) this.publish({ issue: this.describe(report.firstError) });
      return report;
    } catch (error) {
      this.publish({ issue: this.describe(error) });
      return null;
    } finally {
      connection.cancellingStates = true;
      try { await connection.states.cancel(); }
      catch (error) { this.publish({ issue: this.describe(error) }); }
      await connection.pump;
      connection.library.dispose();
      if (this.connection === connection) this.connection = null;
      if (this.selection?.connection === connection) this.selection = null;
      this.retiring = false;
    }
  }

  shutdown(): Promise<LibraryCloseReport | null> { this.stopped = true; return this.close(); }

  private describe(error: unknown): string {
    const variant = this.api && error instanceof this.api.LibraryError ? error.variant : null;
    const messages: Record<string, string> = {
      PermissionDenied: "Library access was denied. Check the application connection.",
      Unavailable: "The library server is unavailable.",
      VersionChanged: "This file changed. The library has refreshed; select the version you want to open.",
      InvalidInput: "The library request is invalid.",
      NotFound: "This item is no longer available.",
      NotReady: "This file is not available locally.",
      Unsupported: "This library operation is not supported.",
      Integrity: "The library response did not match the selected content.",
      Busy: "The library is busy. Close a media item and try again.",
      Closed: "The library is closed.",
      Cancelled: "The library request was cancelled.",
      Derivation: "The library could not produce the requested media.",
      Worker: "The library worker failed.",
      Storage: "The library storage operation failed.",
      Media: "The library media operation failed.",
      Host: "The library host operation failed.",
    };
    const message = messages[variant ?? ""] ?? "The library operation could not finish.";
    return variant ? `${message} (${variant})` : message;
  }

  // Only the separate contract build exposes these actual production owners.
  contractLibrary(): TroveLibrary | null { return this.connection?.library ?? null; }
  contractImage(): WebLibraryImage | null { return this.image; }
  inspect() {
    return { snapshot: this.view.snapshot, closeReport: this.view.closeReport, image: this.image?.inspect() ?? this.lastImage,
      captureFailure: this.captureFailure, video: this.video?.inspect() ?? this.lastVideo,
      thumbnails: this.connection?.thumbnails.inspect() ?? this.view.thumbnails,
      io: this.lastRange ? { ...this.lastRange.counters } : null, pending: this.pending.size };
  }
}
