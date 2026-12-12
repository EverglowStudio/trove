import { releaseReference } from "@trove/media-ui/bindings";
import { mediaError } from "./errors.ts";
import type {
  Api, BackendCapabilities, BackendEvent, BackendRequest, MediaError, TroveMediaBuffer, TroveMediaLease, TroveMediaSession,
} from "@trove/media-ui/bindings";
import type { SourcePresentation } from "./source.ts";
import { VideoSurface } from "./video/surface.ts";
import { CloseErrors } from "./close-result.ts";
import type { BackendCloseResult, SurfaceDisposal } from "./close-result.ts";

type Format = { kind: "Image" | "Video"; mime: string };

/** A platform backend: requests and all playback state remain in the Rust session. */
export class HtmlSurface {
  private element: HTMLImageElement | null = null;
  private video: VideoSurface | null = null;
  private url: string | null = null;
  private blobLease: TroveMediaLease | null = null;
  private listeners: AbortController | null = null;
  private request: BackendRequest | null = null;
  private format: Format | null = null;
  private closing: Promise<SurfaceDisposal> | null = null;
  private acknowledging: Promise<BackendCloseResult> | null = null;
  private closeResult: BackendCloseResult | null = null;

  constructor(private readonly api: Api, private readonly session: TroveMediaSession,
    private readonly source: SourcePresentation, private readonly mount: HTMLElement) {}

  async apply(request: BackendRequest): Promise<void> {
    if (request.target.intent === "Closed") {
      await this.closeBackend(request);
      return;
    }
    if (this.video) return this.video.apply(request);
    const previous = this.request;
    this.request = request;
    if (["Failed", "Unsupported"].includes(this.session.snapshot().phase)) {
      this.disposeSurface();
      return;
    }
    try {
      if (!this.element || previous?.generation !== request.generation) {
        this.disposeSurface();
        const format = await this.detectFormat(request);
        if (!format) { this.report(request, { tag: "Unsupported" }); return; }
        if (format.kind === "Video") {
          this.video = new VideoSurface(this.api, this.session, this.source, this.mount);
          return this.video.apply(request);
        }
        this.format = format;
        let blob: Blob | null = this.source.file ?? await this.remoteBlob(request, format.mime);
        if (this.session.snapshot().generation !== request.generation) {
          // The source materialization completed after its Rust generation was cancelled.
          blob = null;
          this.disposeSurface();
          return;
        }
        this.url = URL.createObjectURL(blob);
        blob = null;
        const element = document.createElement("img");
        element.alt = this.source.name;
        element.decoding = "async";
        this.element = element;
        this.bindEvents(request);
        this.mount.replaceChildren(this.element);
        this.element.src = this.url;
      } else {
        this.bindEvents(request);
      }
    } catch (error) {
      this.disposeSurface();
      if (!this.isCancelled(error)) {
        this.report(request, { tag: "Failed", error: error instanceof this.api.MediaError ? error : mediaError("Browser media failed", "Backend") });
      }
    }
  }

  private isCancelled(error: unknown): boolean {
    return error instanceof this.api.MediaError && ["Closed", "Cancelled", "Stale"].includes(error.variant);
  }

  private report(request: BackendRequest, event: BackendEvent): void {
    try { this.session.reportBackend({ sequence: request.sequence, generation: request.generation, event }); }
    catch (error) { if (!this.isCancelled(error)) throw error; }
  }

  private capabilities(): BackendCapabilities {
    return {
      backend: "html-media", platform: "browser", kind: "Image", container: this.format!.mime,
      videoCodec: null, audioCodec: null, profile: null, output: "HTMLImageElement",
      hardwareDecode: "Pending", seamlessRenewal: "Unsupported", durationUs: null, tracks: [],
    };
  }

  private bindEvents(request: BackendRequest): void {
    this.detachEvents();
    const element = this.element;
    if (!element) return;
    const listeners = new AbortController();
    this.listeners = listeners;
    element.addEventListener("error", () => this.report(request, {
      tag: "Failed", error: mediaError("Browser could not decode media", "Backend"),
    }), { signal: listeners.signal });
    element.addEventListener("load", () => this.report(request, {
      tag: "Opened", capabilities: this.capabilities(),
    }), { signal: listeners.signal });
  }

  private async detectFormat(request: BackendRequest): Promise<Format | null> {
    const length = Math.min(4096, this.source.size);
    const task = this.session.readAt(request.generation, 0n, length, "Visible");
    let buffer: TroveMediaBuffer | null = null;
    let copy: TroveMediaLease | null = null;
    let bytes: Uint8Array<ArrayBuffer> | null = null;
    try {
      buffer = await task.wait();
      // Cover the host copy and bounded temporary serialization copies at the FFI boundary.
      copy = this.session.reserveResource(request.generation, "Compressed", BigInt(length * 3), "Visible");
      bytes = new Uint8Array(length);
      buffer.copyInto(bytes);
      const text = new TextDecoder("latin1").decode(bytes.subarray(0, 32));
      if (bytes[0] === 0x89 && text.slice(1, 4) === "PNG") return { kind: "Image", mime: "image/png" };
      if (bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff) return { kind: "Image", mime: "image/jpeg" };
      if (text.startsWith("GIF87a") || text.startsWith("GIF89a")) return { kind: "Image", mime: "image/gif" };
      if (text.startsWith("RIFF") && text.slice(8, 12) === "WEBP") return { kind: "Image", mime: "image/webp" };
      if (text.slice(4, 8) === "ftyp") return { kind: text.slice(8, 12).startsWith("avi") ? "Image" : "Video", mime: text.slice(8, 12).startsWith("avi") ? "image/avif" : "video/mp4" };
      if (bytes[0] === 0x1a && bytes[1] === 0x45 && bytes[2] === 0xdf && bytes[3] === 0xa3) return { kind: "Video", mime: "video/webm" };
      if (text.startsWith("OggS")) return { kind: "Video", mime: "video/ogg" };
      return null;
    } finally {
      bytes = null;
      if (buffer) releaseReference(buffer);
      if (copy) releaseReference(copy);
      releaseReference(task);
    }
  }

  private async remoteBlob(request: BackendRequest, mime: string): Promise<Blob> {
    const bytes = BigInt(this.source.size);
    const scratch = this.session.reserveResource(request.generation, "Compressed", bytes + 2_097_152n, "Visible");
    let resident: TroveMediaLease | null = null;
    let input: Uint8Array<ArrayBuffer> | null = null;
    const buffers: TroveMediaBuffer[] = [];
    try {
      resident = this.session.reserveResource(request.generation, "Compressed", bytes, "Visible");
      input = new Uint8Array(this.source.size);
      for (let offset = 0; offset < this.source.size; offset += 1_048_576) {
        scratch.ensureCurrent();
        const task = this.session.readAt(request.generation, BigInt(offset), Math.min(1_048_576, this.source.size - offset), "Visible");
        let buffer: TroveMediaBuffer | null = null;
        try {
          buffer = await task.wait();
          buffer.copyInto(input.subarray(offset, offset + 1_048_576));
          buffers.push(buffer);
          buffer = null;
        } finally { if (buffer) releaseReference(buffer); releaseReference(task); }
      }
      resident.ensureCurrent();
      const blob = new Blob([input], { type: mime });
      input = null;
      for (const buffer of buffers) releaseReference(buffer);
      buffers.length = 0;
      resident.finish();
      this.blobLease = resident;
      resident = null;
      return blob;
    } finally {
      input = null;
      for (const buffer of buffers) releaseReference(buffer);
      releaseReference(scratch);
      if (resident) releaseReference(resident);
    }
  }

  private detachEvents(): void {
    this.listeners?.abort();
    this.listeners = null;
  }

  disposeSurface(): void {
    this.video?.stop();
    this.detachEvents();
    const element = this.element;
    this.element = null;
    element?.removeAttribute("src");
    element?.remove();
    this.mount.replaceChildren();
    if (this.url) URL.revokeObjectURL(this.url);
    this.url = null;
    // Drop all platform consumers before releasing the allocation's Rust lease.
    if (this.blobLease) releaseReference(this.blobLease);
    this.blobLease = null;
  }

  closeSurface(): Promise<SurfaceDisposal> {
    return this.closing ??= (async () => {
      const errors = new CloseErrors<MediaError>();
      let drained = true;
      try { this.disposeSurface(); }
      catch (error) { drained = false; errors.add(this.cleanupError(error)); }
      if (this.video) {
        try {
          const video = await this.video.dispose();
          errors.merge(video.result);
          drained &&= video.drained;
        } catch (error) { drained = false; errors.add(this.cleanupError(error)); }
      }
      if (drained) this.video = null;
      return { result: errors.snapshot(), drained };
    })();
  }

  closeBackend(request: BackendRequest, failure: MediaError | null = null): Promise<BackendCloseResult> {
    return this.acknowledging ??= (async () => {
      const disposal = await this.closeSurface();
      const errors = new CloseErrors<MediaError>();
      if (failure !== null) errors.add(failure);
      errors.merge(disposal.result);
      const receipt: BackendCloseResult = { result: errors.snapshot(), drained: disposal.drained,
        acknowledged: false, acknowledgementError: null };
      if (receipt.drained) {
        try {
          // Final ACK never uses report()'s ordinary stale-event suppression.
          this.session.reportBackend({ sequence: request.sequence, generation: request.generation,
            event: { tag: "Closed", result: receipt.result } });
          receipt.acknowledged = true;
        } catch (error) { receipt.acknowledgementError = error; }
      }
      this.closeResult = receipt;
      return receipt;
    })();
  }

  backendCloseResult(): BackendCloseResult | null { return this.closeResult; }
  private cleanupError(error: unknown): MediaError {
    return error instanceof this.api.MediaError ? error : mediaError("Browser media cleanup failed", "Backend");
  }

  resources(): { elements: number; objectUrls: number; video?: ReturnType<VideoSurface["resources"]>["video"] } {
    return this.video?.resources() ?? { elements: Number(this.element !== null), objectUrls: Number(this.url !== null) };
  }
}
