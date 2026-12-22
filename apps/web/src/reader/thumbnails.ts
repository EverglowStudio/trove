import { getTroveFfi, initWebBindings, releaseReference } from "../bindings.ts";
import type {
  Api, FileThumbnailTask, MediaCloseResult, MediaError, TroveFileThumbnails, TroveMediaSession,
} from "../bindings.ts";
import { CloseErrors } from "../close-result.ts";
import { createSource } from "../source.ts";
import type { SourceInput } from "../source.ts";
import { BrowserImageView } from "./image-view.ts";
import { isImageFileName } from "../images/selection.ts";

export interface ThumbnailTarget { input: SourceInput; mount: HTMLElement; }

/** Rust schedules the strip. Files, DOM mounts and decoder leases stay on this thread. */
export class BrowserThumbnails {
  private api: Api | null = null;
  private owner: TroveFileThumbnails | null = null;
  private mounts: readonly ThumbnailTarget[] = [];
  private running: Promise<void> | null = null;
  private closing: Promise<void> | null = null;
  private held: Array<{ image: BrowserImageView; media: TroveMediaSession }> = [];
  private failure: string | null = null;
  private draining = 0;
  private mediaCloseErrors = new CloseErrors<MediaError>();
  private lastClosed: Array<{ compressed: string; decoded: string; resources: number; inFlight: number; closeResult: MediaCloseResult | null }> = [];
  private bootPromise: Promise<void> | null = null;

  private ensureBoot(): Promise<void> {
    if (this.bootPromise) return this.bootPromise;
    this.bootPromise = initWebBindings().then(runtime => {
      this.api = runtime.api;
      this.owner = runtime.api.TroveFileThumbnails.open();
    }, error => {
      this.failure = String(error);
    });
    return this.bootPromise;
  }

  shutdown(): Promise<void> {
    return this.closing ??= this.release();
  }

  private async release(): Promise<void> {
    if (!this.owner && this.bootPromise) await this.bootPromise;
    const owner = this.owner;
    if (!owner) return;
    this.mounts = [];
    await this.handoff(owner, owner.beginClose());
    releaseReference(owner);
    this.owner = null;
  }

  set(targets: readonly ThumbnailTarget[]): Promise<void> {
    if (this.closing) return this.closing;
    if (!this.owner) {
      if (!targets.length && !this.bootPromise) return Promise.resolve();
      return this.ensureBoot().then(() => this.owner ? this.set(targets) : undefined);
    }
    this.mounts = targets;
    const api = this.api ?? getTroveFfi();
    const images = targets.map(({ input }) => "file" in input && isImageFileName(api, input.file.name));
    return this.handoff(this.owner, this.owner.show(images));
  }

  private handoff(owner: TroveFileThumbnails, first: FileThumbnailTask | null): Promise<void> {
    for (const entry of this.held) entry.image.beginClose();
    if (first) this.running = this.run(owner, first);
    return this.running ?? Promise.resolve();
  }

  private async run(owner: TroveFileThumbnails, next: FileThumbnailTask | null): Promise<void> {
    try {
      while (next) {
        const { action, id } = next;
        if (action.tag === "Drain") {
          await this.drain();
          next = owner.finishDrain(id);
        } else {
          if (owner.isCurrent(id)) await this.attach(this.mounts[action.slot]!, owner, id);
          next = owner.finishOpen(id, action.slot);
        }
      }
    } finally {
      this.running = null;
    }
  }

  private async attach(target: ThumbnailTarget, owner: TroveFileThumbnails, id: bigint): Promise<void> {
    let media: TroveMediaSession | null = null;
    try {
      const api = this.api ?? getTroveFfi();
      const source = createSource(api, target.input);
      try { media = api.TroveMediaSession.openSource(source.callback); }
      catch (error) { await source.callback.close(); throw error; }
      if (!owner.isCurrent(id)) return;
      const image = new BrowserImageView(api, media, target.mount, state => {
        target.mount.dataset.phase = state.phase;
        target.mount.title = state.derivative ? "Preview requires a derived image" : state.phase;
      }, () => { target.mount.title = "Thumbnail unavailable"; }, { thumbnail: true });
      this.held.push({ image, media });
      media = null;
    } catch {
      if (owner.isCurrent(id)) target.mount.title = "Thumbnail unavailable";
    } finally {
      if (media) await this.dispose(media);
    }
  }

  private async drain(): Promise<void> {
    this.draining = this.held.length;
    if (this.draining) this.lastClosed = [];
    for (const entry of this.held.splice(0)) {
      try { await entry.image.close(); } catch (error) { this.failure ??= String(error); }
      await this.dispose(entry.media);
      this.draining--;
    }
  }

  private async dispose(media: TroveMediaSession): Promise<void> {
    try {
      const result = await media.close();
      this.mediaCloseErrors.merge(result);
      if (result.firstError !== null) this.failure ??= String(result.firstError);
      if (this.draining) {
        const { budget, closeResult } = media.snapshot();
        this.lastClosed.push({ compressed: String(budget.compressedBytes), decoded: String(budget.decodedBytes),
          resources: budget.resources, inFlight: budget.inFlight, closeResult });
      }
    } catch (error) { this.failure ??= String(error); }
    finally { releaseReference(media); }
  }

  inspect() { return { retained: this.held.length, draining: this.draining, working: this.running !== null,
    lastClosed: [...this.lastClosed], mediaCloseResult: this.mediaCloseErrors.snapshot(), failure: this.failure }; }
}
