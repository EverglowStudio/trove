import { UniffiError } from "@trove/media-ui/bindings";
import type { Api, ImageState, ImageViewport, TroveMediaSession } from "@trove/media-ui/bindings";
import { BrowserImagePipeline } from "../images/pipeline.ts";
import { imageEvidence } from "../images/evidence.ts";

/** One visible surface, observer and clock. Rust owns zoom plans and animation. */
export class BrowserImageView {
  readonly pipeline: BrowserImagePipeline;
  private readonly states: ReturnType<BrowserImagePipeline["image"]["states"]>;
  private readonly pump: Promise<void>;
  private readonly observer: ResizeObserver;
  private frame = 0;
  private retiring = false;
  private cancelling = false;
  private failure: unknown = null;
  private closing: Promise<void> | null = null;
  private readonly onVisibility = () => { if (document.visibilityState !== "visible") this.animate(false); };
  private evidence: ReturnType<typeof imageEvidence> | null = null;

  constructor(private readonly api: Api, media: TroveMediaSession, private readonly mount: HTMLElement,
    private readonly update: (state: ImageState) => void, private readonly issue: (error: unknown) => void,
    options: { thumbnail?: boolean; evidence?: boolean } = {}) {
    this.pipeline = new BrowserImagePipeline(api, media, mount);
    this.states = this.pipeline.image.states();
    this.pump = this.consume();
    this.observer = new ResizeObserver(() => this.resize());
    this.observer.observe(mount);
    this.resize();
    if (options.evidence && import.meta.env.MODE === "contract") {
      this.evidence = imageEvidence(this.pipeline);
      window.__troveImages = this.evidence;
    }
    if (!options.thumbnail) {
      document.addEventListener("visibilitychange", this.onVisibility);
      this.frame = requestAnimationFrame(this.tick);
    }
  }

  private async consume(): Promise<void> {
    try {
      for await (const state of this.states) {
        // Rust plans physical output pixels. Keep the backing store intact and
        // map the actual surface to CSS pixels before publishing its UI state.
        const { canvas } = this.pipeline;
        canvas.style.width = `${canvas.width / devicePixelRatio}px`;
        canvas.style.height = `${canvas.height / devicePixelRatio}px`;
        this.update(state);
      }
    }
    catch (error) {
      if (this.cancelling && error instanceof UniffiError && error.errorName === "UniffiCancelled") return;
      this.failure ??= error;
      this.issue(error);
    }
  }

  private tick = (timestamp: number): void => {
    if (this.retiring) return;
    this.frame = requestAnimationFrame(this.tick);
    if (document.visibilityState !== "visible") return;
    const state = this.pipeline.image.snapshot();
    if (!state.metadata || !state.animating || ["Failed", "Unsupported", "Closing", "Closed"].includes(state.phase)) return;
    void this.pipeline.tick(timestamp).catch(error => this.report(error));
  };

  private report(error: unknown): void {
    if (error instanceof this.api.MediaError && ["Cancelled", "Stale", "Closed"].includes(error.variant)) return;
    this.issue(error);
  }

  private resize(): void {
    if (this.retiring) return;
    const rect = this.mount.getBoundingClientRect();
    const previous = this.pipeline.image.snapshot().viewport;
    const physical = (value: number) => Math.max(1, Math.min(4096, Math.round(value * devicePixelRatio)));
    this.setView({ width: physical(rect.width), height: physical(rect.height),
      zoom: previous?.zoom ?? 1, centerX: previous?.centerX ?? 0.5, centerY: previous?.centerY ?? 0.5 });
  }

  setView(view: ImageViewport): void {
    if (!this.retiring) void this.pipeline.setView(view).catch(error => this.report(error));
  }
  animate(enabled: boolean): void {
    if (!this.retiring) {
      try { this.pipeline.setAnimating(enabled); } catch (error) { this.report(error); }
    }
  }
  beginClose(): void {
    if (this.retiring) return;
    this.retiring = true;
    this.pipeline.canvas.style.visibility = "hidden";
    cancelAnimationFrame(this.frame);
    document.removeEventListener("visibilitychange", this.onVisibility);
    this.observer.disconnect();
    this.pipeline.image.beginClose();
  }
  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.beginClose();
    this.closing = this.drain();
    return this.closing;
  }
  private async drain(): Promise<void> {
    let failure: unknown = null;
    try { await this.pipeline.close(); } catch (error) { failure = error; }
    this.cancelling = true;
    try { await this.states.cancel(); } catch (error) { failure ??= error; }
    await this.pump;
    const final = this.pipeline.image.snapshot();
    this.update(final);
    if (this.evidence) {
      // Keep a plain, final receipt after disposing the actual generated handle.
      const receipt = this.evidence.inspect();
      this.evidence.inspect = () => receipt;
    }
    this.pipeline.dispose();
    failure ??= this.failure;
    if (failure) throw failure;
  }
  resources() { return { elements: this.pipeline.canvas.isConnected ? 1 : 0, objectUrls: 0 }; }
}
