import { ready } from "@trove/media-ui/bindings";
import type { Api, MediaCommand, MediaState, TroveMediaSession } from "@trove/media-ui/bindings";
import { createSource } from "./source.ts";
import type { PlatformSource, SourceInput } from "./source.ts";
import { HtmlSurface } from "./surface.ts";

interface HostView {
  runtime: "loading" | "ready" | "unavailable";
  state: MediaState | null;
  selectedId: string | null;
  busy: boolean;
  issue: string | null;
}
interface Attachment {
  session: TroveMediaSession;
  source: PlatformSource;
  surface: HtmlSurface;
  states: ReturnType<TroveMediaSession["states"]>;
  requests: ReturnType<TroveMediaSession["attachBackend"]>;
  statePump: Promise<void>;
  backendPump: Promise<void>;
  retiring: boolean;
  cancellingStreams: boolean;
  streamFailure: unknown;
}

/** Owns browser lifetimes and mirrors Rust snapshots; it stores no playback state. */
export class WebMediaHost {
  private api: Api | null = null;
  private active: Attachment | null = null;
  private view: HostView = { runtime: "loading", state: null, selectedId: null, busy: false, issue: null };
  private listeners = new Set<() => void>();
  private lifecycle: Promise<void> = Promise.resolve();
  private lastSource: PlatformSource | null = null;
  private stopped = false;
  private boot = ready.then(value => {
    this.api = value.trove_ffi;
    this.publish({ runtime: "ready" });
  }, () => this.publish({ runtime: "unavailable", issue: "The media runtime could not start. Reload this page after the application has been prepared." }));

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };
  getSnapshot = (): HostView => this.view;

  private publish(patch: Partial<HostView>): void {
    this.view = { ...this.view, ...patch };
    for (const listener of this.listeners) listener();
  }

  private enqueue(operation: () => Promise<void>): Promise<void> {
    this.publish({ busy: true, issue: null });
    const next = this.lifecycle.then(operation).catch(error => {
      this.publish({ issue: this.describe(error) });
    });
    this.lifecycle = next;
    void next.then(() => { if (this.lifecycle === next) this.publish({ busy: false }); });
    return next;
  }

  open(input: SourceInput, id: string, mount: HTMLElement): Promise<void> {
    return this.enqueue(async () => {
      await this.boot;
      if (!this.api || this.stopped) return;
      try { await this.closeActive(); }
      catch (error) { this.publish({ issue: `The previous media closed with an error. ${this.describe(error)}` }); }
      const source = createSource(this.api, input);
      let session: TroveMediaSession;
      try { session = this.api.TroveMediaSession.openSource(source.callback); }
      catch (error) { await source.callback.close(); throw error; }
      source.bindSession?.(session);
      const surface = new HtmlSurface(this.api, session, source, mount);
      const attachment: Attachment = {
        session, source, surface, states: session.states(), requests: session.attachBackend(),
        statePump: Promise.resolve(), backendPump: Promise.resolve(),
        retiring: false, cancellingStreams: false, streamFailure: null,
      };
      this.active = attachment;
      this.lastSource = source;
      this.publish({ state: session.snapshot(), selectedId: id });
      attachment.statePump = this.consumeStates(attachment);
      attachment.backendPump = this.consumeBackend(attachment);
    });
  }

  private async consumeStates(attachment: Attachment): Promise<void> {
    try {
      for await (const state of attachment.states) {
        if (this.active === attachment) this.publish({ state });
      }
    } catch (error) {
      this.streamFailed(attachment, error, false);
    }
  }

  private async consumeBackend(attachment: Attachment): Promise<void> {
    try {
      for await (const request of attachment.requests) await attachment.surface.apply(request);
    } catch (error) {
      this.streamFailed(attachment, error, true);
    }
  }

  private streamFailed(attachment: Attachment, error: unknown, backend: boolean): void {
    // Cancelling an in-flight next() rejects with the runtime's typed signal.
    // Suppress it only after this attachment explicitly cancels its streams.
    if (attachment.cancellingStreams && this.api && error instanceof this.api.UniffiError
      && error.errorName === "UniffiCancelled") return;
    attachment.streamFailure ??= error;
    if (this.active !== attachment) return;
    if (backend && !attachment.cancellingStreams) {
      // A failed backend pump cannot consume the Close request. Release its
      // surface and acknowledge failure even if session.close() is already waiting.
      try {
        if (attachment.session.snapshot().closeResult === null) {
          const request = attachment.session.command({ tag: "Close" });
          const workerError = new this.api!.MediaError("Browser backend stream failed", "Worker");
          void attachment.surface.closeSurface().catch(closeError => {
            attachment.streamFailure ??= closeError;
          }).then(() => {
            try { attachment.session.reportBackend({ sequence: request.sequence, generation: request.generation,
              event: { tag: "Closed", error: workerError } }); }
            catch (closeError) { attachment.streamFailure ??= closeError; }
          });
        }
      } catch (closeError) { attachment.streamFailure ??= closeError; }
    }
    if (attachment.retiring) return;
    // A replacement may already be queued. Keep the close bound to the source
    // of this failure, never whichever attachment is active when the queue runs.
    void this.enqueue(() => this.closeActive(attachment));
    this.publish({ issue: this.describe(error) });
  }

  command(command: MediaCommand): void {
    try { this.active?.session.command(command); }
    catch (error) { this.publish({ issue: this.describe(error) }); }
  }

  close(): Promise<void> { return this.enqueue(() => this.closeActive()); }

  private async closeActive(attachment: Attachment | null = this.active): Promise<void> {
    if (!attachment || this.active !== attachment) return;
    attachment.retiring = true;
    let failure: unknown = null;
    try {
      // Keep the backend pump alive: Rust waits for real surface release and Closed.
      await attachment.session.close();
    } catch (error) { failure = error; }
    finally {
      if (this.active === attachment) this.publish({ state: attachment.session.snapshot() });
      attachment.cancellingStreams = true;
      const streams = await Promise.allSettled([attachment.states.cancel(), attachment.requests.cancel()]);
      await Promise.all([attachment.statePump, attachment.backendPump]);
      try { await attachment.surface.closeSurface(); } catch (error) { failure ??= error; }
      attachment.source.file = null;
      attachment.source.videoSubtitles = [];
      attachment.session.dispose();
      if (this.active === attachment) this.active = null;
      for (const result of streams) if (result.status === "rejected" && !failure) failure = result.reason;
      failure ??= attachment.streamFailure;
    }
    if (failure) throw failure;
  }

  shutdown(): Promise<void> {
    this.stopped = true;
    return this.close();
  }

  private describe(error: unknown): string {
    const variant = this.api && error instanceof this.api.MediaError ? error.variant : null;
    const messages: Record<string, string> = {
      InvalidInput: "Use a nonempty file, or a same-server channel with an exact version and size (up to 8 MB).",
      SourceChanged: "The server’s media version changed. Open a channel for the new version.",
      Integrity: "The media server returned a response that did not match the selected version or byte range.",
      Busy: "The current media needs more resources than this viewer can retain. Close it and choose a smaller preview.",
      Unsupported: "This operation is not available for this media source.",
      Io: "The media could not be read. Check the file or the connection to your media server.",
    };
    return messages[variant ?? ""] ?? "The media operation could not finish. Close the media and try again.";
  }

  // Used only by the separate contract build. This is the actual generated object.
  contractSession(): TroveMediaSession | null { return this.active?.session ?? null; }
  inspect() {
    const budget = this.view.state?.budget;
    return {
      runtime: this.view.runtime, phase: this.view.state?.phase ?? null,
      generation: this.view.state?.generation.toString() ?? null,
      observedPositionUs: this.view.state?.observedPositionUs?.toString() ?? null,
      closeError: this.view.state?.closeResult?.error?.variant ?? null,
      closeComplete: this.view.state?.closeResult !== null && this.view.state?.closeResult !== undefined,
      budget: budget ? { compressed: budget.compressedBytes.toString(), decoded: budget.decodedBytes.toString(),
        inFlight: budget.inFlight, resources: budget.resources } : null,
      source: this.lastSource ? { ...this.lastSource.counters } : null,
      surface: this.active?.surface.resources() ?? { elements: 0, objectUrls: 0 },
    };
  }
}
