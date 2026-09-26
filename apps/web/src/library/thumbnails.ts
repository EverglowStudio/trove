import type { Api, LibraryEntry, LibraryThumbnailsCloseReport, LibraryView, TroveLibrary } from "@trove/media-ui/bindings";
import { LibraryThumbnailLayer } from "./thumbnail-layer.ts";
import { isImageFileName } from "../images/selection.ts";

export const thumbnailKey = (entry: Pick<LibraryEntry, "itemId" | "entryId">): string => JSON.stringify([entry.itemId, entry.entryId]);

export function isLibraryThumbnailImage(entry: Pick<LibraryEntry, "kind" | "file" | "displayName">): boolean {
  return entry.kind === "File" && entry.file !== null
    && (entry.file.mediaType.startsWith("image/") || isImageFileName(entry.displayName));
}

/** Physical DOM membership and renderer drain. All work/epochs/capacity stay in Rust. */
export class WebLibraryThumbnails {
  private readonly mounts = new Map<string, HTMLElement>();
  private readonly layers = new Map<string, LibraryThumbnailLayer>();
  private readonly draining = new Map<LibraryThumbnailLayer, Promise<void>>();
  private readonly unused = new Set<Promise<void>>();
  private readonly intersections = new IntersectionObserver(() => this.measureSoon());
  private readonly sizes = new ResizeObserver(() => this.measureSoon());
  private dprQuery: MediaQueryList | null = null;
  private readonly onResize = () => { this.watchDpr(); this.measureSoon(); };
  private readonly onVisibility = () => { if (document.hidden) void this.withdraw(); else this.measureSoon(); };
  private raf: number | null = null;
  private lastIntent: string | null = null;
  private navigating = false;
  private stopped = false;
  private windowClose: Promise<void> | null = null;
  private closing: Promise<void> | null = null;
  private view: LibraryView;
  private closeReport: LibraryThumbnailsCloseReport | null = null;
  private issue: string | null = null;
  private firstPlatformError: string | null = null;
  private cleanupErrors: string[] = [];
  private omittedCleanupErrors = 0;
  private lastClosed: ReturnType<LibraryThumbnailLayer["inspect"]>[] = [];
  private counts = { submissions: 0, opened: 0, retired: 0, peakRenderers: 0, yielded: 0 };

  constructor(private readonly api: Api, private readonly library: TroveLibrary, private readonly changed: () => void) {
    this.view = library.snapshot();
    window.addEventListener("resize", this.onResize);
    window.addEventListener("scroll", this.measureSoon, true);
    document.addEventListener("visibilitychange", this.onVisibility);
    this.watchDpr();
  }
  private watchDpr(): void {
    this.dprQuery?.removeEventListener("change", this.onResize);
    this.dprQuery = matchMedia(`(resolution: ${devicePixelRatio}dppx)`);
    this.dprQuery.addEventListener("change", this.onResize);
  }
  mount(entry: Pick<LibraryEntry, "itemId" | "entryId">, node: HTMLElement): () => void {
    if (this.stopped) return () => {};
    const key = thumbnailKey(entry);
    this.mounts.set(key, node);
    this.intersections.observe(node);
    this.sizes.observe(node);
    this.measureSoon();
    return () => {
      this.intersections.unobserve(node);
      this.sizes.unobserve(node);
      if (this.mounts.get(key) !== node) return;
      this.mounts.delete(key);
      const layer = this.layers.get(key);
      if (layer) layer.hide();
      // A React commit may mount the same visible row again. Measure its final
      // DOM once; an unmounted node still cannot pass the synchronous guard.
      this.measureSoon();
    };
  }
  measureSoon = (): void => {
    if (this.stopped || this.raf !== null) return;
    this.raf = requestAnimationFrame(() => { this.raf = null; this.measure(); });
  };
  private visible(node: HTMLElement): boolean {
    if (!node.isConnected || document.hidden || node.closest("details:not([open])")) return false;
    const box = node.getBoundingClientRect();
    const port = node.closest(".server-library-entries")?.getBoundingClientRect();
    return Boolean(port && box.width > 0 && box.height > 0
      && Math.max(box.left, port.left, 0) < Math.min(box.right, port.right, innerWidth)
      && Math.max(box.top, port.top, 0) < Math.min(box.bottom, port.bottom, innerHeight));
  }
  private visibleEntries(view: LibraryView): LibraryEntry[] {
    return view.entries.filter(entry => {
      const mount = this.mounts.get(thumbnailKey(entry));
      return isLibraryThumbnailImage(entry) && mount && this.visible(mount);
    }).slice(0, 4);
  }
  private measure(): void {
    if (this.stopped || this.navigating) return;
    this.view = this.library.snapshot();
    const entries = this.visibleEntries(this.view);
    const intent = JSON.stringify(entries.map(thumbnailKey));
    // Hide immediately, even while a new DOM intent must await Rust validation.
    const visible = new Set(entries.map(thumbnailKey));
    for (const [key, layer] of this.layers) if (!visible.has(key)) layer.hide();
    if (!entries.length) {
      if (this.lastIntent !== intent || this.view.thumbnails.rows.length) void this.withdraw();
      this.lastIntent = intent;
      return;
    }
    if (this.windowClose || this.view.loading || this.view.thumbnails.validationPending || this.view.thumbnails.closing) return;
    if (intent !== this.lastIntent) {
      // Snapshot/phase changes must never repeat a failed set and retry Host Busy.
      this.lastIntent = intent;
      this.issue = null;
      try {
        this.library.setVisibleThumbnails(this.view.revision, entries);
        this.closeReport = null;
        this.counts.submissions++;
      } catch (error) { this.issue = this.describe(error); }
    }
    this.receive(false);
  }
  retry(): void { this.lastIntent = null; this.measureSoon(); }

  /** Called directly by the existing Library pump, never awaited by foreground work. */
  receive(measure = true): void {
    this.view = this.library.snapshot();
    if (this.view.closing || this.view.closed) { void this.close(); return; }
    if (this.stopped || this.navigating) return;
    const window = this.view.thumbnails;
    const targets = this.visibleEntries(this.view);
    const visible = new Set(targets.map(thumbnailKey));
    for (const [key, layer] of this.layers) {
      const row = window.rows.find(row => thumbnailKey(row.source) === key);
      if (!row || row.phase !== "Ready") {
        if (row?.error) this.issue ??= this.describe(row.error);
        this.retire(layer);
      } else if (!visible.has(key)) layer.hide();
      else layer.refresh();
    }
    if (!this.windowClose && !this.view.loading && !window.validationPending && !window.closing) {
      window.rows.forEach((row, index) => {
        const key = thumbnailKey(row.source);
        if (row.error) this.issue ??= this.describe(row.error);
        if (row.phase !== "Ready" || !visible.has(key) || this.layers.has(key)) return;
        // Closed Media may have returned its Rust slot while its JS observer
        // is still releasing. Bound retained platform owners as well; no work
        // is queued here, and drain completion re-reads the actual Rust view.
        if (this.layers.size + this.unused.size >= 5) return;
        let output: ReturnType<TroveLibrary["thumbnail"]> | null = null;
        try {
          output = this.library.thumbnail(window.visibleEpoch, index);
          const layer = new LibraryThumbnailLayer(this.api, output, {
            current: () => {
              if (this.stopped || this.navigating || this.windowClose) return null;
              const view = this.library.snapshot();
              const mount = this.mounts.get(key);
              if (view.closing || view.closed || !mount || !this.visible(mount)
                || !this.visibleEntries(view).some(entry => thumbnailKey(entry) === key)) return null;
              const rect = mount.getBoundingClientRect();
              const physical = (value: number) => Math.max(1, Math.min(4096, Math.round(value * devicePixelRatio)));
              return { epoch: view.thumbnails.visibleEpoch, mount,
                viewport: { width: physical(rect.width), height: physical(rect.height), zoom: 1, centerX: .5, centerY: .5 } };
            },
            changed: this.changed,
            failed: error => this.platformError(error),
            retire: (value, error) => {
              if (error && !(error instanceof this.api.LibraryError && ["Cancelled", "Closed"].includes(error.variant ?? ""))) {
                this.issue ??= this.describe(error);
              }
              this.retire(value);
            },
          });
          output = null;
          this.layers.set(key, layer);
          this.counts.opened++;
          this.counts.peakRenderers = Math.max(this.counts.peakRenderers, this.layers.size);
          layer.start();
        } catch (error) {
          this.issue ??= this.describe(error);
          if (output) {
            const unused = output;
            const work = (async () => {
              try { await unused.close(); } catch (cleanup) { this.platformError(cleanup); }
              finally { try { unused.dispose(); } catch (cleanup) { this.platformError(cleanup); } }
            })();
            this.unused.add(work);
            void work.then(() => { this.unused.delete(work); this.changed(); });
          }
        }
      });
    }
    // Only a not-yet-reported DOM membership can become a new intent here.
    if (measure) this.measureSoon();
    this.changed();
  }

  private retire(layer: LibraryThumbnailLayer): void {
    if (this.draining.has(layer)) return;
    const key = [...this.layers].find(([, value]) => value === layer)?.[0];
    if (this.library.snapshot().thumbnails.rows.some(row => thumbnailKey(row.source) === key && row.phase === "Yielded")) this.counts.yielded++;
    const work = layer.close().catch(error => [error] as unknown[]).then(errors => {
      for (const error of errors) this.platformError(error);
      for (const [key, value] of this.layers) if (value === layer) this.layers.delete(key);
      try { this.lastClosed = [...this.lastClosed.slice(-4), layer.inspect()]; }
      catch (error) { this.platformError(error); }
      this.counts.retired++;
      this.draining.delete(layer);
      if (!this.stopped) this.receive();
      this.changed();
    });
    this.draining.set(layer, work);
  }
  withdraw(): Promise<void> {
    this.lastIntent = "[]";
    if (this.windowClose) return this.windowClose;
    const view = this.library.snapshot();
    if (!view.closing && !view.closed) {
      try { this.library.setVisibleThumbnails(view.revision, []); }
      catch (error) { this.issue ??= this.describe(error); }
    }
    for (const layer of this.layers.values()) this.retire(layer);
    // Start owned close while every independent Media/Image pump is still alive.
    const join = (async () => {
      try { this.closeReport = await this.library.closeThumbnails(); }
      catch (error) { this.platformError(error); }
      for (const result of await Promise.allSettled([...this.draining.values(), ...this.unused])) {
        if (result.status === "rejected") this.platformError(result.reason);
      }
    })();
    this.windowClose = join;
    void join.then(() => { this.windowClose = null; this.measureSoon(); this.changed(); });
    return join;
  }
  beginNavigation(): Promise<void> { this.navigating = true; return this.withdraw(); }
  endNavigation(): void { this.navigating = false; this.lastIntent = null; this.measureSoon(); }
  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.stopped = true;
    if (this.raf !== null) cancelAnimationFrame(this.raf);
    this.raf = null;
    this.intersections.disconnect();
    this.sizes.disconnect();
    window.removeEventListener("resize", this.onResize);
    window.removeEventListener("scroll", this.measureSoon, true);
    document.removeEventListener("visibilitychange", this.onVisibility);
    this.dprQuery?.removeEventListener("change", this.onResize);
    this.mounts.clear();
    this.closing = this.withdraw();
    return this.closing;
  }
  private describe(error: unknown): string {
    if (error instanceof this.api.LibraryError) return `Library.${error.variant ?? "Unknown"}`;
    if (error instanceof this.api.MediaError) return `Media.${error.variant ?? "Unknown"}`;
    return "Platform";
  }
  private platformError(error: unknown): void {
    const variant = this.describe(error);
    this.issue ??= variant;
    if (this.firstPlatformError === null) this.firstPlatformError = variant;
    else if (this.cleanupErrors.length < 32) this.cleanupErrors.push(variant);
    else this.omittedCleanupErrors++;
  }
  inspect() {
    return { snapshot: this.view.thumbnails, stopped: this.stopped, mounts: this.mounts.size,
      layers: [...this.layers].map(([key, layer]) => ({ key, ...layer.inspect() })),
      draining: this.draining.size, unused: this.unused.size, windowClosing: this.windowClose !== null,
      counts: { ...this.counts }, lastClosed: [...this.lastClosed], closeReport: this.closeReport,
      issue: this.issue, firstPlatformError: this.firstPlatformError, cleanupErrors: [...this.cleanupErrors],
      omittedCleanupErrors: this.omittedCleanupErrors };
  }
}
