import type {
  Api, ImageViewport, LibraryImageCloseReport, LibraryImageView, TroveLibraryImage, TroveLibraryImageOutput,
  TroveMediaSession,
} from "@trove/media-ui/bindings";
import { LibraryImageLayer } from "./image-layer.ts";

/** DOM, observers and renderer lifetimes only. Rust owns selection and work. */
export class WebLibraryImage {
  private view: LibraryImageView;
  private states: ReturnType<TroveLibraryImage["states"]> | null = null;
  private originalStates: ReturnType<TroveMediaSession["states"]> | null = null;
  private readonly root = document.createElement("div");
  private readonly observer = new ResizeObserver(() => this.resize());
  private dprQuery: MediaQueryList | null = null;
  private readonly onResize = () => { this.watchDpr(); this.resize(); };
  private dpr = devicePixelRatio;
  private readonly layers = new Set<LibraryImageLayer>();
  private readonly draining = new Map<LibraryImageLayer, Promise<void>>();
  private readonly pending = new Set<Promise<void>>();
  private pumps: Promise<void>[] = [];
  private originalDrain: Promise<void> | null = null;
  private closing: Promise<LibraryImageCloseReport | null> | null = null;
  private retiring = false;
  private cancelling = false;
  private disposed = false;
  private issue: unknown = null;
  private firstPlatformError: unknown = null;
  private cleanupErrors: unknown[] = [];
  private closeReport: LibraryImageCloseReport | null = null;
  private originalFinal: ReturnType<TroveMediaSession["snapshot"]> | null = null;
  private previewFinal: ReturnType<LibraryImageLayer["inspect"]> | null = null;
  private detailFinal: ReturnType<LibraryImageLayer["inspect"]> | null = null;
  private peakLayers = 0;

  constructor(private readonly api: Api, readonly selection: TroveLibraryImage,
    private readonly original: TroveMediaSession, private readonly drainOriginal: () => Promise<void>,
    private readonly mount: HTMLElement, private readonly update: () => void) {
    this.view = selection.snapshot();
    this.root.className = "library-image-stack";
  }

  start(): void {
    if (this.states || this.retiring) return;
    try {
      this.states = this.selection.states();
      this.originalStates = this.original.states();
      this.pumps = [this.consume(this.states), this.consumeOriginal(this.originalStates)];
      this.observer.observe(this.mount);
      window.addEventListener("resize", this.onResize);
      this.watchDpr();
      this.resize();
    } catch (error) { this.failed(error); }
  }
  private watchDpr(): void {
    this.dprQuery?.removeEventListener("change", this.onResize);
    this.dprQuery = matchMedia(`(resolution: ${devicePixelRatio}dppx)`);
    this.dprQuery.addEventListener("change", this.onResize);
  }
  private resize(patch: Partial<Pick<ImageViewport, "zoom" | "centerX" | "centerY">> = {}): void {
    if (this.retiring) return;
    try {
      const rect = this.mount.getBoundingClientRect();
      this.dpr = devicePixelRatio;
      const physical = (value: number) => Math.max(1, Math.min(4096, Math.round(value * this.dpr)));
      const previous = this.selection.snapshot().viewport;
      this.view = this.selection.setView({ width: physical(rect.width), height: physical(rect.height),
        zoom: previous?.zoom ?? 1, centerX: previous?.centerX ?? .5, centerY: previous?.centerY ?? .5, ...patch });
      this.reconcile();
    } catch (error) { this.issue = error; this.update(); }
  }
  setDraft(patch: Partial<Pick<ImageViewport, "zoom" | "centerX" | "centerY">>): void { this.resize(patch); }
  zoomBy(factor: number): void { this.resize({ zoom: Math.max(1, Math.min(8, (this.view.viewport?.zoom ?? 1) * factor)) }); }

  private async consume(updates: ReturnType<TroveLibraryImage["states"]>): Promise<void> {
    try {
      for await (const _view of updates) {
        const view = this.selection.snapshot();
        this.view = view;
        if (["Closing", "Closed", "Failed"].includes(view.phase)) void this.close();
        else this.reconcile();
        this.update();
      }
      if (!this.retiring) this.failed(new Error("Image selection stream ended before owned close."));
    } catch (error) { this.streamError(error); }
  }
  private async consumeOriginal(updates: ReturnType<TroveMediaSession["states"]>): Promise<void> {
    let closing = false;
    try {
      for await (const state of updates) {
        if (state.phase === "Closing" || state.phase === "Closed") {
          closing = true;
          this.startOriginalDrain();
        }
      }
      if (!closing && !this.retiring) this.failed(new Error("Original media stream ended before Closing/Closed."));
    } catch (error) { this.streamError(error); }
  }
  private streamError(error: unknown): void {
    if (this.cancelling && error instanceof this.api.UniffiError && error.errorName === "UniffiCancelled") return;
    this.failed(error);
  }
  private startOriginalDrain(): void {
    // This direct attachment drain is independent of preparePreview's future.
    this.originalDrain ??= this.drainOriginal().catch(error => { this.recordPlatform(error); if (!this.retiring) this.failed(error); });
  }
  private recordPlatform(error: unknown): void {
    if (this.firstPlatformError === null) this.firstPlatformError = error;
    else if (this.firstPlatformError !== error && !this.cleanupErrors.includes(error)) this.cleanupErrors.push(error);
  }
  private failed(error: unknown): void {
    this.recordPlatform(error);
    this.issue = error;
    void this.close();
    this.update();
  }
  private reconcile(): void {
    if (this.retiring) return;
    for (const layer of this.layers) layer.refresh();
    this.update();
  }

  prepare(): Promise<void> { return this.request(() => this.selection.preparePreview()); }
  detail(): Promise<void> {
    if (this.retiring) return Promise.resolve();
    const epoch = this.selection.snapshot().viewEpoch;
    return this.request(() => this.selection.detail(epoch));
  }
  private request(operation: () => Promise<TroveLibraryImageOutput>): Promise<void> {
    if (this.retiring) return Promise.resolve();
    this.issue = null;
    const epoch = this.selection.snapshot().viewEpoch;
    const work = (async () => {
      let output: TroveLibraryImageOutput | null = null;
      try {
        output = await operation();
        let admissible = !this.retiring;
        if (admissible) {
          try { output.ensureCurrent(this.selection.snapshot().viewEpoch); }
          catch (error) {
            if (!(error instanceof this.api.LibraryError)) throw error;
            if (["Cancelled", "Closed"].includes(error.variant ?? "")) admissible = false;
            else if (error.variant !== "NotReady") throw error;
          }
        }
        if (!admissible) {
          const unused = output;
          output = null;
          try { await unused.close(); } catch (error) { this.failed(error); }
          finally { try { unused.dispose(); } catch (error) { this.failed(error); } }
          return;
        }
        const layer = new LibraryImageLayer(this.api, output, {
          current: () => {
            if (!this.mount.isConnected) void this.close();
            return this.retiring ? null : { view: this.selection.snapshot(), dpr: this.dpr };
          },
          attach: (value, placement) => {
            this.root.style.width = `${placement.clipWidth / this.dpr}px`;
            this.root.style.height = `${placement.clipHeight / this.dpr}px`;
            if (!this.root.isConnected) this.mount.append(this.root);
            if (value.element.parentNode !== this.root) this.root.append(value.element);
          },
          changed: () => this.update(),
          retire: value => this.retire(value),
          invalidated: (value, error) => {
            if (error instanceof this.api.LibraryError && ["Cancelled", "Closed"].includes(error.variant ?? "")) this.retire(value);
            else this.failed(error);
          },
          failed: error => this.failed(error),
        });
        output = null; // The layer now owns every handle and its drain.
        this.layers.add(layer);
        this.peakLayers = Math.max(this.peakLayers, this.layers.size);
        layer.start();
        layer.refresh();
      } catch (error) {
        if (output) {
          this.failed(error);
          try { await output.close(); } catch (cleanup) { this.failed(cleanup); }
          finally { try { output.dispose(); } catch (cleanup) { this.failed(cleanup); } }
        }
        // Presentation only: an old cancelled request must not replace a new view's error.
        if (!this.retiring && this.selection.snapshot().viewEpoch === epoch
          && !(error instanceof this.api.LibraryError && ["Cancelled", "Closed"].includes(error.variant ?? ""))) this.issue = error;
      } finally { this.update(); }
    })();
    this.pending.add(work);
    void work.finally(() => { this.pending.delete(work); this.update(); }).catch(error => this.failed(error));
    return work;
  }

  private retire(layer: LibraryImageLayer): void {
    if (this.draining.has(layer)) return;
    const drain = layer.close().then(errors => {
      if (!this.layers.delete(layer)) return;
      const receipt = layer.inspect();
      if (layer.info.kind === "Preview") this.previewFinal = receipt; else this.detailFinal = receipt;
      if (errors.length) {
        for (const error of errors) this.recordPlatform(error);
        if (!this.retiring) void this.close();
      }
      this.update();
    });
    this.draining.set(layer, drain);
    void drain.finally(() => this.draining.delete(layer)).catch(error => this.failed(error));
  }
  beginClose(): void {
    if (this.retiring) return;
    this.retiring = true;
    this.root.style.visibility = "hidden";
    this.observer.disconnect();
    window.removeEventListener("resize", this.onResize);
    this.dprQuery?.removeEventListener("change", this.onResize);
    try { this.selection.beginClose(); } catch (error) { this.recordPlatform(error); }
    this.startOriginalDrain();
    for (const layer of this.layers) this.retire(layer);
    this.update();
  }
  close(): Promise<LibraryImageCloseReport | null> {
    if (this.closing) return this.closing;
    this.beginClose();
    this.closing = this.finish();
    return this.closing;
  }
  private async finish(): Promise<LibraryImageCloseReport | null> {
    for (const result of await Promise.allSettled([...this.pending, this.originalDrain])) {
      if (result.status === "rejected") this.recordPlatform(result.reason);
    }
    for (const result of await Promise.allSettled([...this.draining.values()])) {
      if (result.status === "rejected") this.recordPlatform(result.reason);
    }
    try { this.closeReport = await this.selection.ownedCancelAndWait(); }
    catch (error) { this.recordPlatform(error); }
    this.view = this.selection.snapshot();
    this.originalFinal = this.original.snapshot();
    this.cancelling = true;
    for (const result of await Promise.allSettled([this.states?.cancel(), this.originalStates?.cancel()])) {
      if (result.status === "rejected") this.recordPlatform(result.reason);
    }
    await Promise.all(this.pumps);
    for (const dispose of [() => this.original.dispose(), () => this.selection.dispose()]) {
      try { dispose(); } catch (error) { this.recordPlatform(error); }
    }
    this.disposed = true;
    this.root.remove();
    this.update();
    return this.closeReport;
  }

  inspect() {
    const layers = [...this.layers].map(layer => layer.inspect());
    return { snapshot: this.view, issue: this.issue, dpr: this.dpr, retiring: this.retiring, disposed: this.disposed,
      original: this.originalFinal ?? this.original.snapshot(), originalDrainStarted: this.originalDrain !== null,
      preview: layers.find(layer => layer.info.kind === "Preview") ?? this.previewFinal,
      detail: layers.find(layer => layer.info.kind === "Detail" && layer.visible) ?? layers.find(layer => layer.info.kind === "Detail") ?? this.detailFinal,
      layers, peakLayers: this.peakLayers, pending: this.pending.size, draining: this.draining.size,
      closeReport: this.closeReport, firstPlatformError: this.firstPlatformError, cleanupErrors: [...this.cleanupErrors] };
  }
  layer(kind: "Preview" | "Detail"): LibraryImageLayer | null {
    return [...this.layers].find(value => value.info.kind === kind && value.inspect().visible) ?? null;
  }
}
