import { releaseReference } from "@trove/media-ui/bindings";
import { mediaError } from "../errors.ts";
import { EncodedPacketSink, MseVideo, VideoInput } from "@weft-media/video";
import type { VideoIO, VideoMetadata } from "@weft-media/video";
import type { Api, BackendCapabilities, BackendEvent, BackendRequest, MediaError, TroveMediaLease, TroveMediaSession } from "@trove/media-ui/bindings";
import type { SourcePresentation } from "../source.ts";
import { CloseErrors } from "../close-result.ts";
import type { SurfaceDisposal } from "../close-result.ts";
import { videoIO } from "./io.ts";

export interface VideoSubtitleInput { file: File; label: string; language: string }
const us = (seconds: number) => BigInt(Math.max(0, Math.round(seconds * 1_000_000)));
interface Sidecar { element: HTMLTrackElement; url: string; lease: TroveMediaLease }
interface SeekFrame { generation: bigint; target: number; pts: number; duration: number; seeked: boolean; presented: number | null }

/** Executes Rust requests; native media owns the clock, decode and frame surfaces. */
export class VideoSurface {
  readonly element = document.createElement("video");
  private request: BackendRequest | null = null;
  private readonly io: VideoIO;
  private metadata: VideoMetadata | null = null;
  private nativeUrl: string | null = null;
  private mse: MseVideo | null = null;
  private work: Promise<void> = Promise.resolve();
  private epoch = new AbortController();
  private events = new AbortController();
  private frame: number | null = null;
  private seek: SeekFrame | null = null;
  private configuring = false;
  private opened = false;
  private stopped = false;
  private closing: Promise<SurfaceDisposal> | null = null;
  private cleanupErrors = new CloseErrors<MediaError>();
  private cleanupDrained = true;
  private reportedFailure: unknown = null;
  private sidecars: Sidecar[] = [];
  private actualAudio: string | null = null;
  private lastPresented: number | null = null;
  private renewedFrames = 0n;
  private renewedRange: { start: number; end: number; renewals: bigint } | null = null;
  private seekFrames = 0;
  private lastSeek: { target: number; pts: number } | null = null;

  constructor(private readonly api: Api, private readonly session: TroveMediaSession,
    private readonly source: SourcePresentation, private readonly mount: HTMLElement) {
    this.io = videoIO(api, session);
    this.element.playsInline = true;
    this.element.preload = "auto";
    this.element.controls = false;
  }

  apply(request: BackendRequest): Promise<void> {
    const old = this.request;
    this.request = request;
    // HtmlSurface owns the final Closed report and its separate acknowledgement.
    const phase = this.session.snapshot().phase;
    if (["Failed", "Unsupported"].includes(phase)) {
      return this.dispose().then(() => {});
    }
    if (this.stopped) return Promise.resolve();
    this.bind(request);
    if (!old || old.generation !== request.generation) {
      this.element.pause();
      for (const track of this.textTracks()) track.mode = "hidden";
      this.seek = null;
      this.epoch.abort();
      this.epoch = new AbortController();
      const signal = this.epoch.signal;
      this.configuring = true;
      // Only one parser/remux operation may own this surface at a time. Requests
      // still enter immediately, so close and latest seek can cancel the work.
      this.work = this.work.then(async () => {
        if (signal.aborted) return;
        await this.configure(request.generation, signal);
      }).catch(error => {
        if (this.stopped && signal.aborted && error !== signal.reason && !this.cancelled(error)) this.cleanupErrors.add(this.error(error));
        else if (!signal.aborted && !this.cancelled(error)) this.fail(error);
      }).then(() => {
        if (!signal.aborted) {
          this.configuring = false;
          try { this.target(); } catch (error) { this.fail(error); }
        }
      });
    } else this.target();
    return Promise.resolve();
  }

  private async configure(generation: bigint, signal: AbortSignal): Promise<void> {
    if (typeof this.element.requestVideoFrameCallback !== "function") this.io.fail("Unsupported");
    const probe = new VideoInput(this.io, generation);
    let expected: { pts: number; duration: number } | null = null;
    try {
      const parsed = await probe.metadata();
      this.metadata = parsed.metadata;
      const target = this.request!.target.seekUs;
      if (target !== null) {
        const packet = await new EncodedPacketSink(parsed.video).getPacket(Number(target) / 1_000_000, { metadataOnly: true });
        if (!packet) this.io.fail("Unsupported");
        expected = { pts: packet.timestamp, duration: packet.duration };
      }
    } finally { await probe.close(); }
    this.io.current(generation);
    if (signal.aborted) return;
    const request = this.request!;
    const metadata = this.metadata!;
    const position = request.target.seekUs === null ? this.element.currentTime : Number(request.target.seekUs) / 1_000_000;
    if (!this.element.isConnected) this.mount.replaceChildren(this.element);
    if (!this.nativeUrl && !this.mse) {
      const nativeMime = `${metadata.container}; codecs="${[metadata.videoCodec, metadata.audioTracks[0]?.codec].filter(Boolean).join(", ")}"`;
      const needsMse = !this.source.file || metadata.audioTracks.length > 1 || !this.element.canPlayType(nativeMime);
      if (needsMse) {
        if (typeof MediaSource === "undefined") this.io.fail("Unsupported");
        this.mse = new MseVideo(this.io, this.element, metadata, (audio, start, end) => {
          this.actualAudio = audio;
          const renewals = this.session.snapshot().sourceRenewals;
          if (renewals > 0n) this.renewedRange = { start, end, renewals };
          if (this.opened) this.reportTracks();
        });
      } else {
        this.nativeUrl = URL.createObjectURL(this.source.file!);
        this.actualAudio = metadata.audioTracks[0]?.id ?? null;
        this.element.src = this.nativeUrl;
      }
      this.attachSidecars(generation);
    }
    if (this.mse) {
      await this.mse.open(signal);
      await this.mse.configure(generation, request.target.audioTrack, signal);
      await this.mse.fill(generation, position);
    }
    this.io.current(generation);
    if (signal.aborted) return;
    if (expected && request.target.seekUs !== null) {
      if (!this.mse && !this.element.seeking && Math.abs(this.element.currentTime - position) <= 0.002
        && this.lastPresented !== null && Math.abs(this.lastPresented - expected.pts) <= 0.002) {
        // The requested frame is already on this unchanged surface. Complete the
        // seek without incrementing Presented: no new compositor frame occurred.
        this.report(request, { tag: "Seeked", positionUs: this.position(this.element.currentTime) });
        this.lastSeek = { target: position, pts: this.lastPresented };
        this.seek = null;
      } else {
        this.seek = { generation, target: position, ...expected, seeked: false, presented: null };
        // currentTime performs a precise seek; fastSeek is intentionally not used.
        this.element.currentTime = position;
      }
    } else if (this.mse && position > 0) this.element.currentTime = position;
    this.selectSubtitles();
  }

  private bind(request: BackendRequest): void {
    this.events.abort();
    this.events = new AbortController();
    if (this.frame !== null) this.element.cancelVideoFrameCallback(this.frame);
    this.frame = null;
    const signal = this.events.signal;
    const on = (name: string, action: () => void) => this.element.addEventListener(name, () => {
      if (signal.aborted || this.stopped) return;
      try { action(); } catch (error) { this.fail(error); }
    }, { signal });
    on("loadeddata", () => {
      this.opened = true;
      this.report(request, { tag: "Opened", capabilities: this.capabilities() });
      this.report(request, { tag: "Resources", decoderScratchBytes: null, gpuBytes: null });
      this.reportTracks();
      this.target();
    });
    on("error", () => this.fail(mediaError("Native video decode failed", "Backend")));
    on("playing", () => { if (!this.element.paused && !this.element.seeking && !this.configuring) this.playback("Playing"); });
    on("pause", () => { if (this.element.paused && !this.configuring) this.playback("Paused"); });
    on("waiting", () => this.playback("Buffering"));
    on("ended", () => this.playback("Ended"));
    on("ratechange", () => {
      const phase = this.session.snapshot().phase;
      if (phase === "Playing" || phase === "Paused" || phase === "Buffering" || phase === "Ended") this.playback(phase);
    });
    on("seeked", () => {
      const seek = this.seek;
      if (!seek || this.element.seeking || seek.generation !== request.generation
        || Math.abs(this.element.currentTime - seek.target) > 0.002) return;
      seek.seeked = true;
      this.completeSeek();
    });
    on("timeupdate", () => this.refill());
    this.element.textTracks.addEventListener("addtrack", () => {
      if (!this.opened || signal.aborted || this.stopped) return;
      try { this.report(request, { tag: "Opened", capabilities: this.capabilities() }); this.selectSubtitles(); }
      catch (error) { this.fail(error); }
    }, { signal });
    if (typeof this.element.requestVideoFrameCallback === "function") {
      const frame = (_now: number, metadata: VideoFrameCallbackMetadata) => {
        if (signal.aborted || this.stopped) return;
        try {
          if (this.opened && (!this.configuring || this.seek)) {
            this.lastPresented = metadata.mediaTime;
            const seek = this.seek;
            if (seek) {
              // Match the actual container packet's PTS, including VFR and long
              // GOP inputs. A timeupdate or a 250 ms tolerance is not frame proof.
              if (seek.generation === request.generation && Math.abs(metadata.mediaTime - seek.pts) <= 0.002) {
                seek.presented = metadata.mediaTime;
                this.completeSeek();
              }
            } else if (!this.element.seeking) this.report(request, { tag: "Presented", positionUs: this.position(metadata.mediaTime) });
            const renewed = this.renewedRange;
            if (renewed && renewed.renewals > this.renewedFrames
              && metadata.mediaTime >= renewed.start && metadata.mediaTime < renewed.end) {
              this.renewedFrames = renewed.renewals;
              this.report(request, { tag: "Opened", capabilities: this.capabilities() });
            }
          }
        } catch (error) { this.fail(error); }
        if (!signal.aborted && !this.stopped) this.frame = this.element.requestVideoFrameCallback(frame);
      };
      this.frame = this.element.requestVideoFrameCallback(frame);
    }
  }

  private completeSeek(): void {
    const seek = this.seek;
    if (!seek?.seeked || seek.presented === null || this.session.snapshot().phase !== "Seeking") return;
    this.seekFrames++;
    this.lastSeek = { target: seek.target, pts: seek.presented };
    this.report(this.request!, { tag: "Seeked", positionUs: this.position(this.element.currentTime) });
    this.report(this.request!, { tag: "Presented", positionUs: this.position(seek.presented) });
    this.seek = null;
    this.target();
  }

  private target(): void {
    const request = this.request;
    if (!request || this.stopped || this.configuring || !this.opened || this.seek) return;
    if (this.element.playbackRate !== request.target.rate) this.element.playbackRate = request.target.rate;
    this.selectSubtitles();
    if (request.target.intent === "Playing") {
      const signal = this.events.signal;
      void this.element.play().catch(error => { if (!signal.aborted && !this.stopped) this.fail(error); });
    } else {
      this.element.pause();
    }
    this.refill();
  }

  private refill(): void {
    const request = this.request;
    if (!this.mse || !request || this.configuring || this.stopped || this.element.seeking || this.seek) return;
    const signal = this.epoch.signal;
    void this.mse.fill(request.generation, this.element.currentTime).catch(error => {
      if (!signal.aborted && !this.cancelled(error)) this.fail(error);
    });
  }

  private attachSidecars(generation: bigint): void {
    const inputs = this.source.videoSubtitles ?? [];
    if (inputs.length > 8 || inputs.reduce((sum, input) => sum + input.file.size, 0) > 262_144) this.io.fail("Busy");
    for (const [index, input] of inputs.entries()) {
      if (!input.file.size || !input.label || input.label.length > 128 || !/^[a-zA-Z-]{2,35}$/.test(input.language)) this.io.fail("Unsupported");
      const lease = this.session.reserveResource(generation, "Compressed", BigInt(input.file.size), "Visible");
      const element = document.createElement("track");
      let url: string | null = null;
      let retained = false;
      try {
        url = URL.createObjectURL(input.file);
        element.kind = "subtitles";
        element.label = input.label;
        element.srclang = input.language;
        element.id = `subtitle:sidecar:${index}`;
        element.src = url;
        element.addEventListener("load", () => {
          if (this.stopped) return;
          try {
            if ((element.track.cues?.length ?? 0) > 10_000) this.io.fail("Busy");
            if (this.opened) this.report(this.request!, { tag: "Opened", capabilities: this.capabilities() });
            this.selectSubtitles();
          } catch (error) { this.fail(error); }
        });
        element.addEventListener("error", () => { if (!this.stopped) this.fail(mediaError("WebVTT could not load", "Backend")); });
        this.element.append(element);
        element.track.mode = "hidden";
        lease.finish();
        this.sidecars.push({ element, url, lease });
        retained = true;
      } finally {
        if (!retained) {
          element.removeAttribute("src"); element.remove();
          if (url) URL.revokeObjectURL(url);
          releaseReference(lease);
        }
      }
    }
  }

  private textTracks(): TextTrack[] { return Array.from(this.element.textTracks).filter(track => ["subtitles", "captions"].includes(track.kind)); }
  private textId(track: TextTrack, index: number): string {
    return this.sidecars.find(sidecar => sidecar.element.track === track)?.element.id || track.id || `subtitle:native:${index}`;
  }
  private availableTextTracks(): TextTrack[] {
    return this.textTracks().filter(track => {
      const sidecar = this.sidecars.find(value => value.element.track === track);
      return !sidecar || sidecar.element.readyState === HTMLTrackElement.LOADED;
    });
  }
  private selectSubtitles(): void {
    if (!this.request) return;
    this.textTracks().forEach((track, index) => {
      const sidecar = this.sidecars.find(value => value.element.track === track);
      track.mode = sidecar && sidecar.element.readyState !== HTMLTrackElement.LOADED ? "hidden"
        : this.textId(track, index) === this.request!.target.subtitleTrack ? "showing" : "disabled";
    });
    if (this.opened) this.reportTracks();
  }
  private reportTracks(): void {
    const subtitles = this.availableTextTracks();
    const index = subtitles.findIndex(track => track.mode === "showing");
    this.report(this.request!, { tag: "TracksSelected", audio: this.actualAudio,
      subtitle: index < 0 ? null : this.textId(subtitles[index]!, index) });
  }

  private capabilities(): BackendCapabilities {
    const metadata = this.metadata!;
    return { backend: this.mse ? "mediabunny-mse" : "html-video", platform: "browser", kind: "Video",
      container: metadata.container, videoCodec: metadata.videoCodec,
      audioCodec: metadata.audioTracks.find(track => track.id === this.actualAudio)?.codec ?? null,
      profile: metadata.videoCodec, output: this.mse ? "HTMLVideoElement/fMP4-remux" : "HTMLVideoElement/original",
      hardwareDecode: "Pending", seamlessRenewal: this.session.snapshot().source.channel.tag === "Renewable"
        ? this.renewedFrames > 0n ? "Supported" : "Pending" : "Unsupported",
      durationUs: us(metadata.duration), tracks: [
        ...metadata.audioTracks.map(track => ({ id: track.id, kind: "Audio" as const, label: track.label })),
        ...this.availableTextTracks().map((track, index) => ({ id: this.textId(track, index), kind: "Subtitle" as const,
          label: track.label || track.language || `Subtitle ${index + 1}` })),
      ] };
  }

  private position(seconds: number): bigint { return us(Math.min(this.metadata?.duration ?? seconds, seconds)); }
  private playback(phase: "Playing" | "Paused" | "Buffering" | "Ended"): void {
    if (!this.opened || this.stopped) return;
    this.report(this.request!, { tag: "Playback", phase, positionUs: this.position(this.element.currentTime),
      rate: this.element.paused ? 0 : this.element.playbackRate });
  }
  private cancelled(error: unknown): boolean {
    return error instanceof this.api.MediaError && ["Stale", "Closed", "Cancelled"].includes(error.variant);
  }
  private error(error: unknown) { return error instanceof this.api.MediaError ? error : mediaError("Video backend failed", "Backend"); }
  private report(request: BackendRequest, event: BackendEvent): boolean {
    try { this.session.reportBackend({ generation: request.generation, sequence: request.sequence, event }); return true; }
    catch (error) { if (!this.cancelled(error)) throw error; return false; }
  }
  private fail(error: unknown): void {
    if (!this.request || this.stopped) return;
    const unsupported = error instanceof this.api.MediaError && error.variant === "Unsupported";
    if (this.report(this.request, unsupported ? { tag: "Unsupported" } : { tag: "Failed", error: this.error(error) }) && !unsupported) {
      this.reportedFailure = error;
    }
    void this.dispose();
  }

  private cleanup(action: () => void): void {
    try { action(); }
    catch (error) { this.cleanupDrained = false; this.cleanupErrors.add(this.error(error)); }
  }

  stop(): void {
    if (this.stopped) return;
    this.stopped = true;
    this.cleanup(() => this.events.abort());
    this.cleanup(() => {
      if (this.frame !== null) this.element.cancelVideoFrameCallback(this.frame);
      this.frame = null;
    });
    this.cleanup(() => this.element.pause());
    this.cleanup(() => this.element.removeAttribute("src"));
    this.cleanup(() => this.element.load());
    this.cleanup(() => this.element.remove());
    this.cleanup(() => this.epoch.abort());
  }

  dispose(): Promise<SurfaceDisposal> {
    if (this.closing) return this.closing;
    this.stop();
    return this.closing = (async () => {
      try { await this.work; } catch (error) { this.cleanupErrors.add(this.error(error)); }
      try { await this.mse?.close(); } catch (error) {
        // MSE can rethrow its retained operation failure. Only that same accepted
        // Failed observation is omitted; distinct cleanup errors keep their order.
        if (error !== this.reportedFailure) this.cleanupErrors.add(this.error(error));
      }
      this.cleanup(() => {
        if (this.nativeUrl) URL.revokeObjectURL(this.nativeUrl);
        this.nativeUrl = null;
      });
      for (const sidecar of this.sidecars) {
        this.cleanup(() => { sidecar.element.track.mode = "disabled"; });
        this.cleanup(() => sidecar.element.removeAttribute("src"));
        this.cleanup(() => sidecar.element.remove());
        this.cleanup(() => URL.revokeObjectURL(sidecar.url));
        this.cleanup(() => releaseReference(sidecar.lease));
      }
      if (this.cleanupDrained) this.sidecars = [];
      this.seek = null;
      const mse = this.mse?.inspect();
      const drained = this.cleanupDrained && (!mse || (mse.sourceBuffers === 0 && mse.inputs === 0
        && mse.objectUrls === 0 && mse.retainedBytes === 0 && mse.activeAppends === 0 && mse.bufferOperation === null));
      return { result: this.cleanupErrors.snapshot(), drained };
    })();
  }

  resources() {
    return { elements: Number(this.element.isConnected), objectUrls: Number(this.nativeUrl !== null)
      + (this.mse?.inspect().objectUrls ?? 0) + this.sidecars.length,
    video: { ...this.mse?.inspect(), frameCallbacks: Number(this.frame !== null), seekFrames: this.seekFrames,
      lastSeek: this.lastSeek, sidecars: this.sidecars.length, renewedFrames: this.renewedFrames.toString(),
      decoderMemory: "unknown", gpuMemory: "unknown", parserHeap: "unknown" } };
  }
}
