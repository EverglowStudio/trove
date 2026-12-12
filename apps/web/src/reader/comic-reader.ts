import { UniffiError, releaseReference } from "@trove/media-ui/bindings";
import { CloseErrors } from "../close-result.ts";
import type {
  Api, ComicDirection, ComicFormat, ComicInfo, ComicIndexPage, ComicMode, ComicReaderState,
  ComicTurn, MediaError, TroveComicPage, TroveComicSession, TroveMediaSession,
} from "@trove/media-ui/bindings";
import { BrowserImageView } from "./image-view.ts";

import type { ComicViewState } from "@trove/media-ui";
export type { ComicViewState } from "@trove/media-ui";
interface PageSurface { page: TroveComicPage; media: TroveMediaSession; image: BrowserImageView; }

/** Materializes only the visible page window. It never extracts or caches a book. */
export class BrowserComicReader {
  private comic: TroveComicSession | null = null;
  private stream: ReturnType<TroveComicSession["states"]> | null = null;
  private pump: Promise<void> = Promise.resolve();
  private opening: Promise<void>;
  private rendering: Promise<void> = Promise.resolve();
  private pages: PageSurface[] = [];
  private pending: ComicReaderState | null = null;
  private current: ComicViewState = { info: null, error: null, reader: null, index: null, indexStart: 0, pages: [] };
  private closed = false;
  private cancelling = false;
  private closing: Promise<void> | null = null;
  private failure: unknown = null;
  private mediaCloseErrors = new CloseErrors<MediaError>();
  private renderedGeneration: bigint | null = null;
  private stripAnchorGeneration: bigint | null = null;
  private stripSlot = 0;
  private stripPosition = 0;
  private readonly viewport = document.createElement("div");
  private readonly resize: ResizeObserver;

  constructor(private readonly api: Api, private readonly media: TroveMediaSession, format: ComicFormat,
    mount: HTMLElement, private readonly update: (state: ComicViewState) => void,
    private readonly issue: (error: unknown) => void) {
    this.viewport.className = "comic-viewport";
    this.viewport.setAttribute("aria-label", "Comic pages");
    mount.replaceChildren(this.viewport);
    this.viewport.addEventListener("scroll", this.measureStrip);
    this.resize = new ResizeObserver(this.measureStrip);
    this.resize.observe(this.viewport);
    this.opening = this.open(format);
    void this.opening.catch(error => {
      if (!this.closed) {
        if (error instanceof this.api.ComicError) this.publish({ error });
        this.issue(error);
      }
    });
  }
  private publish(patch: Partial<ComicViewState>): void {
    this.current = { ...this.current, ...patch };
    this.update(this.current);
  }
  private async open(format: ComicFormat): Promise<void> {
    const comic = await this.api.TroveComicSession.open(this.media, format);
    this.comic = comic;
    if (this.closed) return;
    this.publish({ info: comic.info() });
    this.index(0);
    this.stream = comic.states();
    this.pump = this.consume();
    this.accept(comic.snapshot());
  }
  private async consume(): Promise<void> {
    try { for await (const state of this.stream!) this.accept(state); }
    catch (error) {
      if (this.cancelling && error instanceof UniffiError && error.errorName === "UniffiCancelled") return;
      this.failure ??= error;
      if (!this.closed) this.issue(error);
    }
  }
  private accept(state: ComicReaderState): void {
    if (this.closed || state.closed || (this.current.reader && state.generation <= this.current.reader.generation)) return;
    if (this.stripAnchorGeneration !== null && this.stripAnchorGeneration < state.generation) this.stripAnchorGeneration = null;
    this.publish({ reader: state });
    // The archive reader fences encoded reads; also fence pixels already copied into the image pipeline.
    for (const page of this.pages) page.image.beginClose();
    this.pending = state;
    this.rendering = this.rendering.then(() => this.renderLatest()).catch(error => this.report(error));
  }
  private report(error: unknown): void {
    if ((error instanceof this.api.ComicError || error instanceof this.api.MediaError)
      && ["Cancelled", "Stale", "Closed"].includes(error.variant)) return;
    this.failure ??= error;
    if (!this.closed) this.issue(error);
  }
  private async releasePages(): Promise<void> {
    const pages = this.pages.splice(0);
    for (const page of pages) page.image.beginClose();
    for (const page of pages) {
      try { await page.image.close(); } catch (error) { this.report(error); }
      try { await this.closeMedia(page.media); } catch (error) { this.closeFailed(error); }
      releaseReference(page.media);
      releaseReference(page.page);
    }
  }
  private closeFailed(error: unknown): void {
    // A retained close error is not an ordinary stale/cancelled page event.
    this.failure ??= error;
    if (!this.closed) this.issue(error);
  }
  private async closeMedia(media: TroveMediaSession): Promise<void> {
    const result = await media.close();
    this.mediaCloseErrors.merge(result);
    if (result.firstError !== null) this.closeFailed(result.firstError);
  }
  private async renderLatest(): Promise<void> {
    while (this.pending && !this.closed) {
      const state = this.pending;
      this.pending = null;
      if (this.renderedGeneration === state.generation) continue;
      await this.releasePages();
      if (this.closed || this.comic?.snapshot().generation !== state.generation) continue;
      const strip = state.mode === "VerticalStrip";
      const position = this.stripSlot > 0 ? this.viewport.scrollTop / this.stripSlot : 0;
      this.viewport.classList.toggle("comic-strip", strip);
      this.viewport.classList.toggle("comic-spread", state.mode === "DoublePage");
      const slot = Math.max(1, this.viewport.clientHeight);
      this.viewport.replaceChildren();
      if (strip) this.spacer(state.first * slot);
      const cells = state.visible.map(rank => {
        const cell = document.createElement("div");
        cell.className = "comic-page";
        cell.setAttribute("data-rank", String(rank));
        cell.setAttribute("aria-label", `Page ${rank + 1}`);
        if (strip) cell.style.height = `${slot}px`;
        this.viewport.append(cell);
        return { rank, cell };
      });
      if (strip) {
        this.spacer(Math.max(0, state.pageCount - state.first - state.visible.length) * slot);
        this.viewport.scrollTop = position * slot;
      }
      this.stripSlot = strip ? slot : 0;
      this.stripPosition = strip ? position : 0;
      // Only this generation's complete spacer geometry can position its anchor.
      this.renderedGeneration = state.generation;
      this.positionStrip(state);
      this.publish({ pages: cells.map(({ rank }) => ({ rank, name: this.comic!.pageInfo(rank).name, image: null, error: null })) });
      // Include real scrolling that arrived while the previous owners drained.
      this.measureStrip();
      for (const { rank, cell } of cells) {
        if (this.closed || this.comic?.snapshot().generation !== state.generation) break;
        let page: TroveComicPage | null = null;
        let media: TroveMediaSession | null = null;
        try {
          page = await this.comic.openPage(rank);
          media = page.media();
          if (this.closed || page.generation() !== this.comic.snapshot().generation) {
            await this.closeMedia(media); releaseReference(media); media = null; releaseReference(page); page = null; break;
          }
          const image = new BrowserImageView(this.api, media, cell, value => {
            if (this.closed || this.current.reader?.generation !== state.generation) return;
            this.publish({ pages: this.current.pages.map(entry => entry.rank === rank ? { ...entry, image: value } : entry) });
          }, error => {
            if (!this.closed && this.current.reader?.generation === state.generation) {
              this.publish({ pages: this.current.pages.map(entry => entry.rank === rank ? { ...entry, error: this.errorLabel(error) } : entry) });
              cell.setAttribute("data-error", this.errorLabel(error));
            }
          });
          this.pages.push({ page, media, image });
          page = null; media = null;
        } catch (error) {
          if (media) { try { await this.closeMedia(media); } catch (closeError) { this.closeFailed(closeError); } releaseReference(media); }
          if (page) releaseReference(page);
          if (this.closed) { this.report(error); break; }
          if (this.comic?.snapshot().generation !== state.generation) break;
          cell.textContent = `Page ${rank + 1}: ${this.errorLabel(error)}`;
          this.publish({ pages: this.current.pages.map(entry => entry.rank === rank ? { ...entry, error: this.errorLabel(error) } : entry) });
        }
      }
    }
  }
  private spacer(height: number): void {
    const spacer = document.createElement("div"); spacer.style.height = `${height}px`;
    spacer.setAttribute("aria-hidden", "true"); this.viewport.append(spacer);
  }
  private errorLabel(error: unknown): string {
    return error instanceof this.api.ComicError || error instanceof this.api.MediaError
      ? error.variant : "Unavailable";
  }
  private measureStrip = (): void => {
    const state = this.comic?.snapshot();
    if (this.closed || !state || state.mode !== "VerticalStrip" || state.closed
      || this.renderedGeneration !== state.generation) return;
    const slot = Math.max(1, this.viewport.clientHeight);
    if (this.stripSlot !== slot) {
      // Status rows can resize the viewport after publication. Resize the same
      // generation's geometry before measuring; preserve its fractional anchor.
      (this.viewport.firstElementChild as HTMLElement).style.height = `${state.first * slot}px`;
      for (const cell of this.viewport.querySelectorAll<HTMLElement>(".comic-page")) cell.style.height = `${slot}px`;
      (this.viewport.lastElementChild as HTMLElement).style.height = `${Math.max(0, state.pageCount - state.first - state.visible.length) * slot}px`;
      this.stripSlot = slot;
      this.viewport.scrollTop = this.stripPosition * slot;
    }
    this.stripPosition = this.viewport.scrollTop / slot;
    const first = Math.min(state.pageCount - 1, Math.max(0, Math.floor(this.viewport.scrollTop / slot)));
    const count = Math.min(3, state.pageCount - first, Math.ceil((this.viewport.scrollTop % slot + this.viewport.clientHeight) / slot));
    try { this.accept(this.comic!.setStripWindow(first, count)); } catch (error) { this.report(error); }
  };
  layout(mode: ComicMode, direction: ComicDirection): void {
    if (!this.comic || this.closed) return;
    try { this.navigate(this.comic.setLayout(mode, direction)); } catch (error) { this.report(error); }
  }
  turn(turn: ComicTurn): void {
    if (!this.comic || this.closed) return;
    try { this.navigate(this.comic.turn(turn)); } catch (error) { this.report(error); }
  }
  goTo(rank: number): void {
    if (!this.comic || this.closed) return;
    try { this.navigate(this.comic.goTo(rank)); } catch (error) { this.report(error); }
  }
  private navigate(state: ComicReaderState): void {
    if (state.mode === "VerticalStrip") this.stripAnchorGeneration = state.generation;
    this.accept(state);
    // A no-op Go may reuse the already committed generation. Otherwise the
    // renderer retains only this latest anchor until its old pages finish close.
    this.positionStrip(state);
    this.measureStrip();
  }
  private positionStrip(state: ComicReaderState): void {
    if (this.stripAnchorGeneration !== state.generation || this.renderedGeneration !== state.generation) return;
    this.stripPosition = state.first;
    this.viewport.scrollTop = state.first * this.stripSlot;
    this.stripAnchorGeneration = null;
  }
  index(start: number): void {
    if (!this.comic || this.closed || start < 0 || start >= this.comic.snapshot().pageCount) return;
    try {
      const info = this.comic.info();
      const index = this.comic.indexPage(start === 0 ? null : { archiveKey: info.archiveKey, next: start }, 8);
      this.publish({ index, indexStart: start });
    } catch (error) { this.report(error); }
  }
  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closed = true;
    this.pending = null;
    this.stripAnchorGeneration = null;
    this.resize.disconnect();
    this.viewport.removeEventListener("scroll", this.measureStrip);
    for (const page of this.pages) page.image.beginClose();
    // Before archive admission completes, source cancellation stops index work.
    if (!this.comic) {
      try { this.media.command({ tag: "Close" }); } catch (error) { this.failure ??= error; }
    }
    this.closing = this.drain();
    return this.closing;
  }
  private async drain(): Promise<void> {
    try { await this.opening; } catch (error) { this.report(error); }
    // The archive reader first requests cooperative cancellation. Keep its waiter alive
    // while page/image owners drain; it cannot complete with their leases held.
    const archiveClose = this.comic?.close().catch(error => { this.failure ??= error; });
    await this.rendering;
    await this.releasePages();
    this.viewport.remove();
    await archiveClose;
    if (this.comic) this.publish({ reader: this.comic.snapshot() });
    this.cancelling = true;
    try { await this.stream?.cancel(); } catch (error) { this.failure ??= error; }
    await this.pump;
    if (this.comic) releaseReference(this.comic); this.comic = null;
    if (this.failure) throw this.failure;
  }
  resources() { return { elements: this.pages.reduce((sum, page) => sum + page.image.resources().elements, 0), objectUrls: 0,
    mediaCloseResult: this.mediaCloseErrors.snapshot() }; }
}
