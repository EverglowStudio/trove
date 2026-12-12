import { UniffiError, releaseReference } from "@trove/media-ui/bindings";
import type {
  Api, LibraryImageOutputInfo, LibraryImagePlacement, LibraryImageView, TroveLibraryImageOutput, TroveMediaSession,
} from "@trove/media-ui/bindings";
import { BrowserImagePipeline } from "../images/pipeline.ts";

interface LayerHost {
  current(): { view: LibraryImageView; dpr: number } | null;
  attach(layer: LibraryImageLayer, placement: LibraryImagePlacement): void;
  changed(): void;
  retire(layer: LibraryImageLayer): void;
  invalidated(layer: LibraryImageLayer, error: unknown): void;
  failed(error: unknown): void;
}

/** One actual PNG, its renderer leases, and its typed close results. */
export class LibraryImageLayer {
  readonly info: LibraryImageOutputInfo;
  readonly element = document.createElement("div");
  readonly media: TroveMediaSession;
  readonly pipeline: BrowserImagePipeline;
  private imageStates: ReturnType<BrowserImagePipeline["image"]["states"]> | null = null;
  private mediaStates: ReturnType<TroveMediaSession["states"]> | null = null;
  private pumps: Promise<void>[] = [];
  private rendering: Promise<void> | null = null;
  private closing: Promise<unknown[]> | null = null;
  private retiring = false;
  private cancelling = false;
  private failure: unknown = null;
  private placement: LibraryImagePlacement | null = null;
  private dpr = 1;
  private final: ReturnType<LibraryImageLayer["liveReceipt"]> | null = null;

  constructor(private readonly api: Api, readonly output: TroveLibraryImageOutput, private readonly host: LayerHost) {
    this.info = output.info();
    this.media = output.media();
    this.element.className = "library-image-layer";
    this.element.dataset.kind = this.info.kind;
    this.element.style.visibility = "hidden";
    try {
      this.pipeline = new BrowserImagePipeline(api, this.media, this.element, {
        beforeDraw: () => this.currentPlacement() !== null,
        afterDraw: () => this.commit(),
      });
    } catch (error) {
      this.host.failed(error);
      try { releaseReference(this.media); } catch (cleanup) { this.host.failed(cleanup); }
      throw error;
    }
    this.pipeline.canvas.style.maxWidth = "none";
    this.pipeline.canvas.style.maxHeight = "none";
    this.pipeline.canvas.setAttribute("aria-label", `Library ${this.info.kind.toLowerCase()}`);
  }

  start(): void {
    // The selection adopts this layer before any stream can fail during setup.
    try {
      this.imageStates = this.pipeline.image.states();
      this.mediaStates = this.media.states();
      this.pumps = [this.consumeImage(this.imageStates), this.consumeMedia(this.mediaStates)];
    } catch (error) { this.streamError(error); }
  }

  private async consumeImage(updates: ReturnType<BrowserImagePipeline["image"]["states"]>): Promise<void> {
    try {
      for await (const _state of updates) this.host.changed();
      if (!this.retiring) this.streamError(new Error("Image stream ended before renderer close."));
    } catch (error) { this.streamError(error); }
  }
  private async consumeMedia(updates: ReturnType<TroveMediaSession["states"]>): Promise<void> {
    try {
      for await (const state of updates) {
        if (state.phase === "Closing" || state.phase === "Closed") {
          this.host.retire(this);
        }
      }
      if (!this.retiring) this.streamError(new Error("Output media stream ended before close."));
    } catch (error) { this.streamError(error); }
  }
  private streamError(error: unknown): void {
    if (this.cancelling && error instanceof UniffiError && error.errorName === "UniffiCancelled") return;
    this.failure ??= error;
    this.host.failed(error);
  }

  private currentPlacement(): LibraryImagePlacement | null {
    if (this.retiring) return null;
    try {
      const current = this.host.current();
      if (!current) { this.hide(); return null; }
      // Rust owns epoch, full source revalidation, output identity and placement.
      const placement = this.output.ensureCurrent(current.view.viewEpoch);
      this.placement = placement;
      this.dpr = current.dpr;
      return placement;
    } catch (error) {
      this.hide();
      if (error instanceof this.api.LibraryError && error.variant === "NotReady") return null;
      this.host.invalidated(this, error);
      return null;
    }
  }

  private complete(): boolean {
    const receipt = this.pipeline.image.snapshot().submitted;
    return receipt !== null && receipt.width === this.info.outputPixels.width && receipt.height === this.info.outputPixels.height;
  }

  private commit(): void {
    // Runs immediately after the actual draw. A small PNG Fit is never labelled Detail.
    if (!this.complete()) { this.host.changed(); return; }
    const placement = this.currentPlacement();
    if (!placement) return;
    try {
      const { x, y, width, height } = placement;
      Object.assign(this.element.style, {
        left: `${x / this.dpr}px`, top: `${y / this.dpr}px`,
        width: `${width / this.dpr}px`, height: `${height / this.dpr}px`,
      });
      // Each canvas keeps its opaque checkerboard behind alpha, so a Tile does
      // not blend a second copy of the Preview through its transparent pixels.
      this.pipeline.canvas.style.backgroundPosition = `${-x / this.dpr}px ${-y / this.dpr}px`;
      this.host.attach(this, placement);
      this.element.style.visibility = "visible";
      this.host.changed();
    } catch (error) {
      this.hide();
      this.failure ??= error;
      this.host.failed(error);
    }
  }

  refresh(): void {
    if (!this.currentPlacement()) return;
    if (this.complete()) this.commit();
    else this.render();
  }
  private render(): void {
    if (this.retiring || this.rendering) return;
    const { width, height } = this.info.outputPixels;
    // Decode the complete returned PNG; never crop it using the original ROI.
    const work = this.pipeline.setView({ width, height, zoom: 1, centerX: .5, centerY: .5 }).catch(error => {
      if (error instanceof this.api.MediaError && ["Cancelled", "Stale", "Closed"].includes(error.variant)) {
        const phase = this.media.snapshot().phase;
        if (this.retiring || phase === "Closing" || phase === "Closed") { this.host.retire(this); return; }
      }
      this.failure ??= error;
      this.host.failed(error);
    });
    this.rendering = work;
    void work.then(() => {
      this.rendering = null;
      // A watch may have completed while this candidate was deferred at draw.
      if (!this.retiring && this.currentPlacement() && !this.complete()) this.render();
    });
  }
  hide(): void { this.element.style.visibility = "hidden"; }

  close(): Promise<unknown[]> {
    if (this.closing) return this.closing;
    this.retiring = true;
    this.hide();
    const errors: unknown[] = [];
    try { this.output.beginClose(); } catch (error) { errors.push(error); }
    this.closing = this.drain(errors);
    return this.closing;
  }
  private async drain(errors: unknown[]): Promise<unknown[]> {
    // Do not release input or frame accounting while a real decoder is running.
    try { await this.pipeline.close(); } catch (error) { errors.push(error); }
    try { await this.output.close(); } catch (error) { errors.push(error); }
    this.cancelling = true;
    for (const result of await Promise.allSettled([this.imageStates?.cancel(), this.mediaStates?.cancel()])) {
      if (result.status === "rejected") errors.push(result.reason);
    }
    await Promise.all(this.pumps);
    this.final = this.liveReceipt();
    for (const dispose of [() => this.pipeline.dispose(), () => releaseReference(this.media), () => releaseReference(this.output)]) {
      try { dispose(); } catch (error) { errors.push(error); }
    }
    this.element.remove();
    if (this.failure !== null) errors.unshift(this.failure);
    return errors;
  }

  private liveReceipt() {
    return { info: this.info, placement: this.placement, dpr: this.dpr,
      renderer: this.pipeline.inspect(), media: this.media.snapshot(),
      visible: this.element.isConnected && this.element.style.visibility === "visible",
      complete: this.complete(), retiring: this.retiring };
  }
  inspect() { return this.final ?? this.liveReceipt(); }
  sample(points: { x: number; y: number }[]) {
    if (points.length > 32 || this.final) throw new Error("Pixel observation is bounded to 32 points on a live output.");
    const canvas = this.pipeline.canvas;
    const context = canvas.getContext("2d");
    if (!context) throw new Error("No real canvas for pixel observation.");
    return points.map(({ x, y }) => {
      if (!Number.isInteger(x) || !Number.isInteger(y) || x < 0 || y < 0 || x >= canvas.width || y >= canvas.height) throw new Error("Pixel outside the actual submitted PNG.");
      return Array.from(context.getImageData(x, y, 1, 1).data);
    });
  }
}
