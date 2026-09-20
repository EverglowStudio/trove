import type {
  Api, BackendCapabilities, BackendEvent, BackendRequest, TroveMediaBuffer, TroveMediaLease, TroveMediaSession,
} from "@trove/media-ui/bindings";
import type { PlatformSource } from "./source.ts";

type Format = { kind: "Image" | "Video"; mime: string };
const us = (seconds: number) => BigInt(Math.max(0, Math.round(seconds * 1_000_000)));

/** A platform backend: requests and all playback state remain in the Rust session. */
export class HtmlSurface {
  private element: HTMLImageElement | HTMLVideoElement | null = null;
  private url: string | null = null;
  private blobLease: TroveMediaLease | null = null;
  private listeners: AbortController | null = null;
  private frame: number | null = null;
  private request: BackendRequest | null = null;
  private format: Format | null = null;

  constructor(private readonly api: Api, private readonly session: TroveMediaSession,
    private readonly source: PlatformSource, private readonly mount: HTMLElement) {}

  async apply(request: BackendRequest): Promise<void> {
    const previous = this.request;
    this.request = request;
    if (request.target.intent === "Closed") {
      this.disposeSurface();
      this.report(request, { tag: "Closed", error: null });
      return;
    }
    if (["Failed", "Unsupported"].includes(this.session.snapshot().phase)) {
      this.disposeSurface();
      return;
    }
    try {
      if (!this.element || previous?.generation !== request.generation) {
        this.disposeSurface();
        const format = await this.detectFormat(request);
        if (!format) { this.report(request, { tag: "Unsupported" }); return; }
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
        if (format.kind === "Image") {
          const element = document.createElement("img");
          element.alt = this.source.name;
          element.decoding = "async";
          this.element = element;
        } else {
          const element = document.createElement("video");
          element.playsInline = true;
          element.preload = "auto";
          // Native controls would mutate playback outside the Rust command contract.
          element.controls = false;
          this.element = element;
        }
        this.bindEvents(request);
        this.mount.replaceChildren(this.element);
        this.element.src = this.url;
      } else {
        this.bindEvents(request);
        this.applyTarget(request);
      }
    } catch (error) {
      this.disposeSurface();
      if (!this.isCancelled(error)) {
        this.report(request, { tag: "Failed", error: error instanceof this.api.MediaError ? error : new this.api.MediaError("Browser media failed", "Backend") });
      }
    }
  }

  private isCancelled(error: unknown): boolean {
    return error instanceof this.api.MediaError && ["Closed", "Cancelled", "Stale"].includes(error.variant ?? "");
  }

  private report(request: BackendRequest, event: BackendEvent): void {
    try { this.session.reportBackend({ sequence: request.sequence, generation: request.generation, event }); }
    catch (error) { if (!this.isCancelled(error)) throw error; }
  }

  private capabilities(element: HTMLImageElement | HTMLVideoElement): BackendCapabilities {
    const duration = element instanceof HTMLVideoElement && Number.isFinite(element.duration) ? us(element.duration) : null;
    return {
      backend: "html-media", platform: "browser", kind: this.format!.kind, container: this.format!.mime,
      videoCodec: null, audioCodec: null, profile: null, output: element instanceof HTMLVideoElement ? "HTMLVideoElement" : "HTMLImageElement",
      hardwareDecode: "Pending", seamlessRenewal: "Unsupported", durationUs: duration, tracks: [],
    };
  }

  private bindEvents(request: BackendRequest): void {
    this.detachEvents();
    const element = this.element;
    if (!element) return;
    const listeners = new AbortController();
    this.listeners = listeners;
    const on = (name: string, callback: () => void) => element.addEventListener(name, () => {
      try { callback(); } catch { this.report(request, { tag: "Failed", error: new this.api.MediaError("Browser event failed", "Backend") }); }
    }, { signal: listeners.signal });
    on("error", () => this.report(request, { tag: "Failed", error: new this.api.MediaError("Browser could not decode media", "Backend") }));
    if (element instanceof HTMLImageElement) {
      on("load", () => this.report(request, { tag: "Opened", capabilities: this.capabilities(element) }));
      return;
    }
    const playback = (phase: "Playing" | "Paused" | "Buffering" | "Ended") => this.report(request, {
      tag: "Playback", phase, positionUs: us(element.currentTime), rate: element.paused ? 0 : element.playbackRate,
    });
    on("loadeddata", () => {
      this.report(request, { tag: "Opened", capabilities: this.capabilities(element) });
      this.applyTarget(request);
    });
    on("playing", () => { if (!element.paused && !element.seeking) playback("Playing"); });
    on("pause", () => { if (element.paused && this.session.snapshot().capabilities) playback("Paused"); });
    on("waiting", () => { if (this.session.snapshot().capabilities) playback("Buffering"); });
    on("ended", () => playback("Ended"));
    on("ratechange", () => {
      const state = this.session.snapshot();
      // Rate changes do not prove that playback started or buffering ended.
      if (!element.seeking && state.capabilities
        && ["Playing", "Paused", "Buffering", "Ended"].includes(state.phase)) {
        this.report(request, { tag: "Playback", phase: state.phase,
          positionUs: us(element.currentTime), rate: element.paused ? 0 : element.playbackRate });
      }
    });
    on("seeked", () => {
      // A queued event is evidence only for the currently requested, completed platform seek.
      if (element.seeking || request.target.seekUs === null || this.session.snapshot().phase !== "Seeking"
        || Math.abs(element.currentTime - Number(request.target.seekUs) / 1_000_000) > 0.25) return;
      this.report(request, { tag: "Seeked", positionUs: us(element.currentTime) });
      this.applyTarget(request);
    });
    if ("requestVideoFrameCallback" in element) {
      const frame = (_now: number, metadata: VideoFrameCallbackMetadata) => {
        if (listeners.signal.aborted) return;
        if (this.session.snapshot().capabilities && !element.seeking) this.report(request, { tag: "Presented", positionUs: us(metadata.mediaTime) });
        this.frame = element.requestVideoFrameCallback(frame);
      };
      this.frame = element.requestVideoFrameCallback(frame);
    }
  }

  private applyTarget(request: BackendRequest): void {
    const element = this.element;
    if (!(element instanceof HTMLVideoElement) || element.readyState < HTMLMediaElement.HAVE_CURRENT_DATA) return;
    if (this.session.snapshot().phase === "Seeking" && request.target.seekUs !== null) {
      element.currentTime = Number(request.target.seekUs) / 1_000_000;
      return;
    }
    element.playbackRate = request.target.rate;
    if (request.target.intent === "Playing") {
      void element.play().catch(() => {
        if (!this.listeners?.signal.aborted && this.request === request) this.report(request, { tag: "Failed", error: new this.api.MediaError("Browser could not start playback", "Backend") });
      });
    } else {
      element.pause();
    }
  }

  private async detectFormat(request: BackendRequest): Promise<Format | null> {
    const length = Math.min(4096, this.source.size);
    const task = this.session.readAt(request.generation, 0n, length, "Visible");
    let buffer: TroveMediaBuffer | null = null;
    let copy: TroveMediaLease | null = null;
    let bytes: Uint8Array | null = null;
    try {
      buffer = await task.wait();
      // Cover the host copy and bounded temporary serialization copies at the FFI boundary.
      copy = this.session.reserveResource(request.generation, "Compressed", BigInt(length * 3), "Visible");
      bytes = buffer.copyBytes();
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
      buffer?.dispose();
      copy?.dispose();
      task.dispose();
    }
  }

  private async remoteBlob(request: BackendRequest, mime: string): Promise<Blob> {
    const bytes = BigInt(this.source.size);
    const scratch = this.session.reserveResource(request.generation, "Compressed", bytes + 2_097_152n, "Visible");
    let resident: TroveMediaLease | null = null;
    let parts: BlobPart[] = [];
    const buffers: TroveMediaBuffer[] = [];
    try {
      resident = this.session.reserveResource(request.generation, "Compressed", bytes, "Visible");
      for (let offset = 0; offset < this.source.size; offset += 1_048_576) {
        scratch.ensureCurrent();
        const task = this.session.readAt(request.generation, BigInt(offset), Math.min(1_048_576, this.source.size - offset), "Visible");
        let buffer: TroveMediaBuffer | null = null;
        try {
          buffer = await task.wait();
          let copy: Uint8Array | null = buffer.copyBytes();
          if (!(copy.buffer instanceof ArrayBuffer)) { copy = null; throw new this.api.MediaError("Expected owned browser bytes", "Integrity"); }
          parts.push(new Uint8Array(copy.buffer, copy.byteOffset, copy.byteLength));
          copy = null;
          buffers.push(buffer);
          buffer = null;
        } finally { buffer?.dispose(); task.dispose(); }
      }
      resident.ensureCurrent();
      const blob = new Blob(parts, { type: mime });
      parts = [];
      for (const buffer of buffers) buffer.dispose();
      buffers.length = 0;
      resident.finish();
      this.blobLease = resident;
      resident = null;
      return blob;
    } finally {
      parts = [];
      for (const buffer of buffers) buffer.dispose();
      scratch.dispose();
      resident?.dispose();
    }
  }

  private detachEvents(): void {
    this.listeners?.abort();
    this.listeners = null;
    if (this.frame !== null && this.element instanceof HTMLVideoElement) this.element.cancelVideoFrameCallback(this.frame);
    this.frame = null;
  }

  disposeSurface(): void {
    this.detachEvents();
    const element = this.element;
    this.element = null;
    if (element instanceof HTMLVideoElement) { element.pause(); element.removeAttribute("src"); element.load(); }
    else element?.removeAttribute("src");
    element?.remove();
    this.mount.replaceChildren();
    if (this.url) URL.revokeObjectURL(this.url);
    this.url = null;
    // Drop all platform consumers before releasing the allocation's Rust lease.
    this.blobLease?.dispose();
    this.blobLease = null;
  }

  resources(): { elements: number; objectUrls: number } {
    return { elements: Number(this.element !== null), objectUrls: Number(this.url !== null) };
  }
}
