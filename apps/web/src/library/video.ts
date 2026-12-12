import { releaseReference } from "@trove/media-ui/bindings";
import type { LibraryEntry, LibraryVideoStream, MediaState, TroveLibrary, TroveLibraryMedia, TroveLibraryVideoProbe, TroveMediaSession } from "@trove/media-ui/bindings";

/** Owns the source-only handles and UI draft. Rust owns the command and publication. */
export class WebLibraryVideo {
  private original: TroveLibraryMedia | null = null;
  private observed: TroveMediaSession | null = null;
  private probe: TroveLibraryVideoProbe | null = null;
  private work: Promise<void> | null = null;
  private closing: Promise<void> | null = null;
  private phase: "Inspecting" | "Choosing" | "Remuxing" | "Opened" | "Failed" | "Closing" | "Closed" = "Inspecting";
  private tracks: LibraryVideoStream[] = [];
  private selected = new Set<number>();
  private issue: unknown = null;
  private cleanupErrors: unknown[] = [];
  private originalClosed = false;
  private originalState: MediaState | null = null;
  private output: ReturnType<TroveLibraryMedia["info"]> | null = null;
  retiring = false;

  constructor(private readonly library: TroveLibrary, readonly entry: LibraryEntry,
    private readonly changed: () => void) {}

  start(): Promise<void> {
    if (this.work || this.original || this.retiring) return this.work ?? Promise.resolve();
    return this.launch(async () => {
      if (this.retiring || !this.entry.file) return;
      this.original = await this.library.openEntry(this.entry);
      this.observed = this.original.media();
      if (this.retiring) { this.original.beginClose(); return; }
      this.probe = await this.library.probeVideo(this.original);
      if (this.retiring) return;
      this.tracks = this.probe.streams();
      this.phase = "Choosing";
    });
  }

  select(index: number, enabled: boolean): void {
    if (this.phase !== "Choosing" || this.retiring || !this.tracks.some(track => track.index === index && track.kind !== "Other")) return;
    if (enabled) this.selected.add(index); else this.selected.delete(index);
    this.changed();
  }

  create(attach: (output: TroveLibraryMedia) => Promise<void>): Promise<void> {
    const probe = this.probe;
    if (!probe || this.phase !== "Choosing" || this.work || this.retiring || !this.selected.size) return Promise.resolve();
    const indices = [...this.selected].sort((a, b) => a - b);
    this.phase = "Remuxing";
    return this.launch(async () => {
      if (this.retiring) return;
      const output = await this.library.remoteRemux(probe, indices);
      let transferred = false;
      try {
        if (this.retiring) return;
        this.output = output.info();
        // The existing media host takes ownership even if its queued attachment is stale.
        transferred = true;
        await attach(output);
        if (!this.retiring) this.phase = "Opened";
      } finally {
        if (!transferred) {
          try { await output.close(); } catch (error) { this.cleanupErrors.push(error); }
          finally { releaseReference(output); }
        }
      }
    });
  }

  private launch(operation: () => Promise<void>): Promise<void> {
    const work = Promise.resolve().then(operation).catch(error => {
      this.issue ??= error;
      if (!this.retiring) this.phase = "Failed";
    }).finally(() => {
      if (this.work === work) this.work = null;
      this.changed();
    });
    this.work = work;
    this.changed();
    return work;
  }

  beginClose(): void {
    if (this.retiring) return;
    this.retiring = true;
    this.phase = "Closing";
    try { this.original?.beginClose(); } catch (error) { this.cleanupErrors.push(error); }
    this.changed();
  }

  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.beginClose();
    this.closing = this.finish();
    return this.closing;
  }

  private async finish(): Promise<void> {
    // Cancelling a JS observer is not the server's completion acknowledgement.
    await this.work;
    try { await this.original?.close(); this.originalClosed = this.original !== null; }
    catch (error) { this.cleanupErrors.push(error); }
    try { if (this.observed) this.originalState = this.observed.snapshot(); }
    catch (error) { this.cleanupErrors.push(error); }
    for (const dispose of [() => this.probe && releaseReference(this.probe), () => this.observed && releaseReference(this.observed), () => this.original && releaseReference(this.original)]) {
      try { dispose(); } catch (error) { this.cleanupErrors.push(error); }
    }
    this.probe = null;
    this.observed = null;
    this.original = null;
    this.phase = "Closed";
    this.changed();
  }

  inspect() {
    return { phase: this.phase, itemId: this.entry.itemId, name: this.entry.displayName,
      tracks: this.tracks, selected: [...this.selected].sort((a, b) => a - b), retiring: this.retiring,
      pending: this.work ? 1 : 0, issue: this.issue, cleanupErrors: [...this.cleanupErrors],
      originalClosed: this.originalClosed, originalState: this.originalState, output: this.output };
  }
}
