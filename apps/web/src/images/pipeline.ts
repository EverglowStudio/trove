import { releaseReference } from "@trove/media-ui/bindings";
import { mediaError } from "../errors.ts";
import type {
  Api, ImageHeader, ImageViewport, MediaError, TroveImageSession, TroveImageWork,
  TroveMediaBuffer, TroveMediaLease, TroveMediaSession,
} from "@trove/media-ui/bindings";
import { imageDecoder, type BrowserImageDecoder, type BrowserImageDecoderConstructor } from "./codecs.ts";

const nowUs = () => BigInt(Math.floor(performance.now() * 1000));
const rgbaBytes = (width: number, height: number) => BigInt(Math.ceil(width * 4 / 64) * 64 * height);

/** Synchronous platform submission hooks; false leaves the candidate unsubmitted. */
export interface ImageSubmission {
  beforeDraw(): boolean;
  afterDraw(): void;
}

/** Browser objects and lifecycle only; the real Rust session selects all work. */
export class BrowserImagePipeline {
  readonly image: TroveImageSession;
  readonly canvas = document.createElement("canvas");
  private input: Uint8Array<ArrayBuffer> | null = null;
  private inputLease: TroveMediaLease | null = null;
  private probeLease: TroveMediaLease | null = null;
  private bitmap: ImageBitmap | null = null;
  private decoder: BrowserImageDecoder | null = null;
  private gifDecoderType: BrowserImageDecoderConstructor | null = null;
  private displayed: TroveImageWork | null = null;
  private loading: Promise<void> | null = null;
  private rendering: Promise<void> | null = null;
  private closing: Promise<void> | null = null;
  private closed = false;
  private readonly startedAt = performance.now();
  private counters = { sourceReads: 0, maxReadBytes: 0, realDecodes: 0, drawSubmissions: 0,
    staleDrops: 0, activeDecodes: 0, peakActiveDecodes: 0,
    firstDecodeLatencyMs: null as number | null, firstSubmissionLatencyMs: null as number | null,
    decoderScratchBytes: null, gpuBytes: null };

  constructor(private readonly api: Api, private readonly media: TroveMediaSession, mount: HTMLElement,
    private readonly submission?: ImageSubmission) {
    this.image = api.TroveImageSession.open(media);
    this.canvas.setAttribute("aria-label", "Image preview");
    this.canvas.style.maxWidth = "100%";
    this.canvas.style.maxHeight = "100%";
    // Alpha remains visible against an actual checkerboard, not a flattened PNG.
    this.canvas.style.background = "repeating-conic-gradient(#ddd 0 25%, #fff 0 50%) 0 / 16px 16px";
    mount.replaceChildren(this.canvas);
  }

  load(): Promise<void> {
    this.loading ??= this.loadInput();
    return this.loading;
  }

  private async loadInput(): Promise<void> {
    try {
      const state = await this.image.probe();
      if (state.derivative) return; // No full read or decode of giant input.
      const header = state.header;
      if (!header) throw this.error("Integrity");
      // Browsers do not promise TIFF decoding. Do not interpret a canvas crop as
      // a tile reader or silently send it to another server/format.
      if (header.format === "Tiff") throw this.error("Unsupported");
      this.inputLease = this.image.reserveInput();
      this.input = await this.readInput(state.sourceGeneration, Number(state.source.size));
      this.inputLease.finish();
      if (this.closed) throw this.error("Cancelled");
      if (header.format === "Gif") await this.openGif(header);
      else await this.openStill(header);
    } catch (error) {
      // Input/probe failure belongs to the unchanged source, not a zoom request.
      this.image.reportFailure(this.image.snapshot().generation, this.asMediaError(error));
      throw error;
    }
  }

  private async readInput(generation: bigint, size: number): Promise<Uint8Array<ArrayBuffer>> {
    const bytes = new Uint8Array(size);
    for (let offset = 0; offset < size;) {
      if (this.closed) throw this.error("Cancelled");
      const length = Math.min(1024 * 1024, size - offset);
      const task = this.media.readAt(generation, BigInt(offset), length, "Visible");
      let buffer: TroveMediaBuffer | null = null;
      try {
        buffer = await task.wait();
        buffer.copyInto(bytes.subarray(offset, offset + length));
        this.counters.sourceReads++;
        this.counters.maxReadBytes = Math.max(this.counters.maxReadBytes, length);
      } finally {
        if (buffer) releaseReference(buffer);
        releaseReference(task);
      }
      offset += length;
    }
    return bytes;
  }

  private async openStill(header: ImageHeader): Promise<void> {
    this.probeLease = this.image.reserveProbeSurface();
    const mime = header.format === "Png" ? "image/png" : "image/jpeg";
    let blob: Blob | null = new Blob([this.input!], { type: mime });
    try {
      // Full decode is deliberately limited by the Rust header admission check.
      // The persistent bitmap is budgeted independently of two frame surfaces.
      this.bitmap = await createImageBitmap(blob, {
        imageOrientation: "from-image", premultiplyAlpha: "premultiply", colorSpaceConversion: "default",
      });
      this.counters.realDecodes++;
      this.counters.firstDecodeLatencyMs ??= performance.now() - this.startedAt;
      this.probeLease.finish();
      if (this.closed) throw this.error("Cancelled");
      this.image.configure({ width: this.bitmap.width, height: this.bitmap.height, frameCount: 1, loopCount: 1 });
    } finally { blob = null; }
  }

  private async openGif(header: ImageHeader): Promise<void> {
    const Decoder = imageDecoder();
    if (!Decoder || !await Decoder.isTypeSupported("image/gif")) throw this.error("Unsupported");
    if (this.closed) throw this.error("Cancelled");
    this.decoder = new Decoder({ data: this.input!, type: "image/gif", colorSpaceConversion: "default", preferAnimation: true });
    await this.decoder.tracks.ready;
    if (this.closed) throw this.error("Cancelled");
    const track = this.decoder.tracks.selectedTrack;
    if (!track || !Number.isInteger(track.frameCount) || track.frameCount < 1) throw this.error("Integrity");
    this.image.configure({ width: header.storedWidth, height: header.storedHeight,
      frameCount: track.frameCount, loopCount: Number.isFinite(track.repetitionCount) ? track.repetitionCount + 1 : null });
    this.gifDecoderType = Decoder;
    this.decoder.close(); this.decoder = null;
  }

  async setView(view: ImageViewport): Promise<void> {
    // Invalidate immediately, even while an old unabortable decode is draining.
    this.image.setView(view);
    await this.load();
    if (!this.image.snapshot().derivative) await this.render();
  }

  setAnimating(animating: boolean): void { this.image.setAnimating(animating); }

  /** Feed requestAnimationFrame timestamps; Rust controls timing/frame choice. */
  async tick(timestampMs: number): Promise<void> {
    if (this.closed || this.rendering || this.image.snapshot().derivative) return;
    if (this.image.advance(BigInt(Math.max(0, Math.floor(timestampMs * 1000))))) await this.render();
  }

  private render(): Promise<void> {
    if (this.rendering) return this.rendering;
    const operation = this.renderLatest();
    this.rendering = operation;
    void operation.finally(() => { if (this.rendering === operation) this.rendering = null; }).catch(() => {});
    return operation;
  }

  private async renderLatest(): Promise<void> {
    while (!this.closed) {
      const pass = this.image.nextPass();
      if (!pass) return;
      const work = this.image.beginFrame(pass);
      const request = work.request();
      let frame: VideoFrame | null = null;
      let candidate: OffscreenCanvas | null = null;
      let retained = false;
      let drew = false;
      this.counters.activeDecodes++;
      this.counters.peakActiveDecodes = Math.max(this.counters.peakActiveDecodes, this.counters.activeDecodes);
      try {
        let source: CanvasImageSource;
        let duration: bigint | null = null;
        if (this.gifDecoderType) {
          // A decoder per candidate prevents retaining a growing cross-frame
          // decoder cache. Sequential GIF reconstruction can be expensive;
          // internal peak scratch is still measured separately, never guessed.
          this.decoder = new this.gifDecoderType({ data: this.input!, type: "image/gif",
            colorSpaceConversion: "default", preferAnimation: true });
          await this.decoder.tracks.ready;
          // Await real decode completion on cancellation. Do not refund its lease
          // merely because a racing view no longer wants the result.
          const result = await this.decoder.decode({ frameIndex: request.frameIndex, completeFramesOnly: true });
          frame = result.image;
          this.counters.realDecodes++;
          this.counters.firstDecodeLatencyMs ??= performance.now() - this.startedAt;
          if (!result.complete) throw this.error("Integrity");
          source = frame;
          duration = frame.duration === null ? null : BigInt(frame.duration);
        } else if (this.bitmap) source = this.bitmap;
        else throw this.error("Closed");
        work.ensureCurrent();
        const metadata = this.image.snapshot().metadata!;
        if (frame && (frame.displayWidth !== metadata.width || frame.displayHeight !== metadata.height)) throw this.error("Integrity");
        candidate = new OffscreenCanvas(request.outputWidth, request.outputHeight);
        const context = candidate.getContext("2d", { alpha: true, colorSpace: "srgb" });
        if (!context) throw this.error("Unsupported");
        const r = request.region;
        context.drawImage(source, r.x, r.y, r.width, r.height, 0, 0, candidate.width, candidate.height);
        const bytes = rgbaBytes(metadata.width, metadata.height) + 2n * rgbaBytes(candidate.width, candidate.height);
        work.decoded(candidate.width, candidate.height, duration, bytes);
        work.ensureCurrent();
        // A deferred external placement must exit this loop, not repeatedly decode the same pass.
        if (this.submission && !this.submission.beforeDraw()) return;
        // No await between generation validation and actual draw/submission.
        this.canvas.width = candidate.width;
        this.canvas.height = candidate.height;
        const destination = this.canvas.getContext("2d", { alpha: true, colorSpace: "srgb" });
        if (!destination) throw this.error("Unsupported");
        destination.drawImage(candidate, 0, 0);
        drew = true;
        work.submitted(nowUs());
        this.counters.drawSubmissions++;
        this.counters.firstSubmissionLatencyMs ??= performance.now() - this.startedAt;
        // Resizing replaced the old backing store before its lease is released.
        if (this.displayed) releaseReference(this.displayed);
        this.displayed = work;
        retained = true;
        this.submission?.afterDraw();
      } catch (error) {
        if (drew) {
          this.canvas.width = 0; this.canvas.height = 0;
          if (this.displayed) releaseReference(this.displayed); this.displayed = null;
        }
        work.failed(this.asMediaError(error));
        if (this.expectedCancellation(error)) this.counters.staleDrops++;
        else throw error;
      } finally {
        frame?.close();
        this.decoder?.close(); this.decoder = null;
        if (candidate) { candidate.width = 0; candidate.height = 0; candidate = null; }
        if (!retained) releaseReference(work);
        this.counters.activeDecodes--;
      }
    }
  }

  inspect() {
    return { state: this.image.snapshot(), budget: this.media.snapshot().budget,
      counters: { ...this.counters }, canvas: { width: this.canvas.width, height: this.canvas.height,
        attached: this.canvas.isConnected }, closed: this.closed,
      memoryMeaning: "Rust reservations and owned surfaces; not browser process RSS or decoder/GPU bounds" };
  }

  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closed = true;
    this.image.beginClose();
    this.closing = (async () => {
      // Loading and a decoder that cannot be interrupted retain their leases.
      await Promise.allSettled([this.loading, this.rendering]);
      this.decoder?.close(); this.decoder = null;
      this.gifDecoderType = null;
      this.bitmap?.close(); this.bitmap = null;
      this.canvas.width = 0; this.canvas.height = 0; this.canvas.remove();
      if (this.displayed) releaseReference(this.displayed); this.displayed = null;
      if (this.probeLease) releaseReference(this.probeLease); this.probeLease = null;
      this.input = null;
      if (this.inputLease) releaseReference(this.inputLease); this.inputLease = null;
      await this.image.close();
    })();
    return this.closing;
  }

  /** Call after close and after all state consumers have stopped. */
  dispose(): void { releaseReference(this.image); }

  private error(variant: MediaError["variant"]) { return mediaError("Image backend could not complete the operation", variant); }
  private asMediaError(error: unknown) { return error instanceof this.api.MediaError ? error : this.error("Backend"); }
  private expectedCancellation(error: unknown): boolean {
    return error instanceof this.api.MediaError && ["Cancelled", "Stale", "Closed"].includes(error.variant);
  }
}
