import { ready, releaseReference } from "@trove/media-ui/bindings";
import type { MediaCloseResult, MediaError, TroveMediaSession } from "@trove/media-ui/bindings";
import { CloseErrors } from "../close-result.ts";
import { createSource } from "../source.ts";
import type { SourceInput } from "../source.ts";
import { BrowserImageView } from "./image-view.ts";
import { isImageFileName } from "../images/selection.ts";

export interface ThumbnailTarget { id: string; input: SourceInput; mount: HTMLElement; }

/** Four visible file thumbnails; old decodes drain before the next batch starts. */
export class BrowserThumbnails {
  private wanted: readonly ThumbnailTarget[] = [];
  private revision = 0;
  private stopped = false;
  private running: Promise<void> | null = null;
  private held: Array<{ image: BrowserImageView; media: TroveMediaSession }> = [];
  private finished = 0;
  private failure: string | null = null;
  private draining = 0;
  private mediaCloseErrors = new CloseErrors<MediaError>();
  private lastClosed: Array<{ compressed: string; decoded: string; resources: number; inFlight: number; closeResult: MediaCloseResult | null }> = [];

  private async closeMedia(media: TroveMediaSession): Promise<void> {
    const result = await media.close();
    this.mediaCloseErrors.merge(result);
    if (result.firstError !== null) this.failure ??= String(result.firstError);
  }

  shutdown(): Promise<void> {
    this.stopped = true;
    return this.set([]);
  }

  set(targets: readonly ThumbnailTarget[]): Promise<void> {
    this.wanted = this.stopped ? [] : targets.slice(0, 4);
    this.revision++;
    for (const entry of this.held) entry.image.beginClose();
    if (!this.running) {
      this.running = this.reconcile();
    }
    return this.running;
  }
  private async reconcile(): Promise<void> {
    try {
      const api = await ready;
      while (this.finished !== this.revision) {
        const revision = this.revision;
        this.draining = this.held.length;
        this.lastClosed = [];
        for (const entry of this.held.splice(0)) {
          try { await entry.image.close(); } catch (error) { this.failure ??= String(error); }
          try { await this.closeMedia(entry.media); } catch (error) { this.failure ??= String(error); }
          const { budget, closeResult } = entry.media.snapshot();
          this.lastClosed.push({ compressed: String(budget.compressedBytes), decoded: String(budget.decodedBytes), resources: budget.resources,
            inFlight: budget.inFlight, closeResult });
          releaseReference(entry.media);
          this.draining--;
        }
        if (revision !== this.revision) continue;
        for (const target of this.wanted) {
          if (revision !== this.revision) break;
          // Explicit image hints avoid opening movies/archives just for a list icon.
          if (!("file" in target.input) || !isImageFileName(target.input.file.name)) continue;
          let media: TroveMediaSession | null = null;
          try {
            const source = createSource(api, target.input);
            try { media = api.TroveMediaSession.openSource(source.callback); }
            catch (error) { await source.callback.close(); throw error; }
            if (revision !== this.revision) { await this.closeMedia(media); releaseReference(media); media = null; break; }
            const image = new BrowserImageView(api, media, target.mount, state => {
              target.mount.dataset.phase = state.phase;
              target.mount.title = state.derivative ? "Preview requires a derived image" : state.phase;
            }, () => { target.mount.title = "Thumbnail unavailable"; }, { thumbnail: true });
            this.held.push({ image, media }); media = null;
          } catch (error) {
            if (media) { try { await this.closeMedia(media); } catch (closeError) { this.failure ??= String(closeError); } releaseReference(media); }
            target.mount.title = "Thumbnail unavailable";
          }
        }
        this.finished = revision;
      }
    } finally {
      // Release ownership before this async operation settles. A later promise
      // callback leaves a window where new mounts see a finished runner as busy.
      this.running = null;
    }
  }
  inspect() { return { retained: this.held.length, draining: this.draining, working: this.running !== null,
    lastClosed: [...this.lastClosed], mediaCloseResult: this.mediaCloseErrors.snapshot(), failure: this.failure }; }
}
