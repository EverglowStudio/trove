import { UniffiError, releaseReference } from "@trove/media-ui/bindings";
import type { Api, ImageViewport, TroveLibraryThumbnail, TroveMediaSession } from "@trove/media-ui/bindings";
import { BrowserImagePipeline } from "../images/pipeline.ts";

interface ThumbnailHost {
  current(): { epoch: bigint; viewport: ImageViewport; mount: HTMLElement } | null;
  changed(): void;
  retire(layer: LibraryThumbnailLayer, error?: unknown): void;
  failed(error: unknown): void;
}

/** A returned PNG and its actual browser leases; no source or derivation owner. */
export class LibraryThumbnailLayer {
  readonly element = document.createElement("span");
  readonly info: ReturnType<TroveLibraryThumbnail["info"]>;
  readonly media: TroveMediaSession;
  readonly pipeline: BrowserImagePipeline;
  private imageStates: ReturnType<BrowserImagePipeline["image"]["states"]> | null = null;
  private mediaStates: ReturnType<TroveMediaSession["states"]> | null = null;
  private pumps: Promise<void>[] = [];
  private rendering: Promise<void> | null = null;
  private refreshPending = false;
  private closing: Promise<unknown[]> | null = null;
  private retiring = false;
  private cancelling = false;
  private failure: unknown = null;
  private guardError: string | null = null;
  private final: ReturnType<LibraryThumbnailLayer["receipt"]> | null = null;

  constructor(private readonly api: Api, readonly output: TroveLibraryThumbnail, private readonly host: ThumbnailHost) {
    this.info = output.info();
    this.media = output.media();
    this.element.className = "library-thumbnail-layer";
    this.element.style.visibility = "hidden";
    try {
      this.pipeline = new BrowserImagePipeline(api, this.media, this.element, {
        beforeDraw: () => this.current() !== null,
        afterDraw: () => this.commit(),
      });
    } catch (error) {
      this.host.failed(error);
      try { releaseReference(this.media); } catch (cleanup) { this.host.failed(cleanup); }
      throw error;
    }
    this.pipeline.canvas.setAttribute("aria-label", "Library thumbnail");
  }

  start(): void {
    try {
      this.imageStates = this.pipeline.image.states();
      this.pumps.push(this.consumeImage(this.imageStates));
      this.mediaStates = this.media.states();
      this.pumps.push(this.consumeMedia(this.mediaStates));
      this.refresh();
    } catch (error) { this.failed(error); }
  }
  private async consumeImage(states: NonNullable<LibraryThumbnailLayer["imageStates"]>): Promise<void> {
    try {
      for await (const _state of states) this.host.changed();
      if (!this.retiring) this.failed(new Error("Thumbnail image stream ended before close."));
    } catch (error) { this.streamError(error); }
  }
  private async consumeMedia(states: NonNullable<LibraryThumbnailLayer["mediaStates"]>): Promise<void> {
    try {
      for await (const state of states) {
        if (state.phase === "Closing" || state.phase === "Closed") this.host.retire(this);
      }
      if (!this.retiring) this.failed(new Error("Thumbnail media stream ended before close."));
    } catch (error) { this.streamError(error); }
  }
  private streamError(error: unknown): void {
    if (this.cancelling && error instanceof UniffiError && error.errorName === "UniffiCancelled") return;
    this.failed(error);
  }
  private failed(error: unknown): void {
    this.failure ??= error;
    this.host.retire(this, error);
  }

  private current(): ReturnType<ThumbnailHost["current"]> {
    if (this.retiring) return null;
    try {
      const current = this.host.current();
      if (!current) { this.hide(); return null; }
      // The pipeline has just checked ImageWork; no await may separate this
      // output guard from its draw, or the second check from DOM attachment.
      this.output.ensureCurrent(current.epoch);
      return current;
    } catch (error) {
      this.hide();
      if (error instanceof this.api.LibraryError && error.variant === "NotReady") return null;
      this.guardError = error instanceof this.api.LibraryError ? error.variant : "Unexpected";
      this.host.retire(this, error);
      return null;
    }
  }
  private commit(): void {
    const current = this.current();
    if (!current || !this.pipeline.image.snapshot().submitted) return;
    if (this.element.parentNode !== current.mount) current.mount.append(this.element);
    this.element.style.visibility = "visible";
    this.host.changed();
  }
  refresh(): void {
    const current = this.current();
    if (!current) return;
    if (this.rendering) { this.refreshPending = true; return; }
    const state = this.pipeline.image.snapshot();
    const previous = state.viewport;
    if (previous?.width === current.viewport.width && previous.height === current.viewport.height && state.submitted) {
      this.commit();
      return;
    }
    // The viewport is the real cell in physical pixels. ImageState chooses
    // the whole PNG's fit; no Original region or ROI geometry is reconstructed.
    const work = this.pipeline.setView(current.viewport).catch(error => {
      const phase = this.media.snapshot().phase;
      if (error instanceof this.api.MediaError && ["Cancelled", "Stale", "Closed"].includes(error.variant)
        && (this.retiring || phase === "Closing" || phase === "Closed")) {
        this.host.retire(this);
      } else this.failed(error);
    });
    this.rendering = work;
    void work.then(() => {
      this.rendering = null;
      // Coalesce only an actual resize/validation event received during decode.
      const refresh = this.refreshPending;
      this.refreshPending = false;
      if (!this.retiring && refresh) this.refresh();
    });
  }
  hide(): void { this.element.style.visibility = "hidden"; }

  close(): Promise<unknown[]> {
    if (this.closing) return this.closing;
    this.retiring = true;
    this.hide();
    this.element.remove();
    const errors: unknown[] = [];
    try { this.output.beginClose(); } catch (error) { errors.push(error); }
    this.closing = this.drain(errors);
    return this.closing;
  }
  private async drain(errors: unknown[]): Promise<unknown[]> {
    // Detach has already happened; uninterruptible decode still owns its leases.
    try { await this.pipeline.close(); } catch (error) { errors.push(error); }
    try { await this.output.close(); } catch (error) { errors.push(error); }
    this.cancelling = true;
    for (const result of await Promise.allSettled([this.imageStates?.cancel(), this.mediaStates?.cancel()])) {
      if (result.status === "rejected") errors.push(result.reason);
    }
    await Promise.all(this.pumps);
    try { this.final = this.receipt(); } catch (error) { errors.push(error); }
    for (const dispose of [() => this.pipeline.dispose(), () => releaseReference(this.media), () => releaseReference(this.output)]) {
      try { dispose(); } catch (error) { errors.push(error); }
    }
    if (this.failure !== null && !errors.includes(this.failure)) errors.unshift(this.failure);
    return errors;
  }
  private receipt() {
    return { info: this.info, renderer: this.pipeline.inspect(), media: this.media.snapshot(),
      attached: this.element.isConnected, visible: this.element.isConnected && this.element.style.visibility === "visible",
      retiring: this.retiring, guardError: this.guardError };
  }
  inspect() { return this.final ?? this.receipt(); }
}
