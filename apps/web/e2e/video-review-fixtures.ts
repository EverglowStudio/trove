import type { Page } from "playwright/test";
import type { BackendReport, TroveMediaLease, TroveMediaSession } from "@trove/media-ui/bindings";

interface RenewalBodyError {
  operation: "read" | "cancel";
  name: string;
  domException: boolean;
  signalAborted: boolean;
  sameAbortReason: boolean;
}

interface RenewalSessionEvent {
  stage: "renew-start" | "renew-return" | "renew-throw" | "backend-return" | "backend-throw";
  phase: string;
  generation: string;
  sequence: string;
  error: string | null;
  thrown: string | null;
  report: { generation: string; sequence: string; event: string; error: string | null;
    result: { firstError: string | null; cleanupErrors: (string | null)[]; omittedCleanupErrors: number } | null } | null;
}

interface RemoveLease {
  id: number;
  bytes: string | null;
  generation: string | null;
  inspectionError: string | null;
}
interface RemoveSample {
  stage: string;
  timeMs: number;
  event: { type: string; trusted: boolean; phase: number } | null;
  phase: string | null;
  generation: string | null;
  sequence: string | null;
  compressed: string | null;
  resources: number | null;
  retained: number;
  hostCompressed: string | null;
  hostGeneration: string | null;
  updating: boolean | null;
  mediaState: MediaSource["readyState"] | null;
  attached: boolean;
  completionObserved: boolean;
  belowRetained: boolean;
  hostBelowRetained: boolean;
  lease: RemoveLease | null;
}
interface RemoveEvidence {
  armed: boolean;
  mode: "seek" | "close";
  triggered: boolean;
  generation: string;
  commandGeneration: string;
  retained: number;
  updatingAtRequest: boolean;
  cancellationWhileRemoving: boolean;
  leaseLostWhileRemoving: boolean;
  abortsDuringRemove: number;
  trustedUpdateend: boolean;
  trustedSourceclose: boolean;
  appendBeforeDrain: boolean;
  closeComplete: boolean;
  samples: RemoveSample[];
  dropped: number;
}
declare global {
  interface Window {
    __videoContractRenewBody: { headers: number; bytes: number; pending: number; errors: RenewalBodyError[] };
    __videoContractRenewSession: { events: RenewalSessionEvent[]; dropped: number };
    __videoContractAllocations: { enabled: boolean; uint8: number; arrayBuffer: number; calls: number };
    __videoContractRemove: RemoveEvidence;
  }
}

/** Observe the real returned body/reader; no fabricated fetch response or read. */
export async function observeRenewBody(page: Page) {
  await page.addInitScript(() => {
    const evidence = window.__videoContractRenewBody = { headers: 0, bytes: 0, pending: 0,
      errors: [] as RenewalBodyError[] };
    const fetch = window.fetch.bind(window);
    window.fetch = async (input, init) => {
      const response = await fetch(input, init);
      if (new URL(response.url).pathname !== "/__video-contract__/renew" || !response.body) return response;
      evidence.headers++;
      const recordError = (operation: RenewalBodyError["operation"], error: unknown) => {
        evidence.errors.push({ operation,
          name: error instanceof Error || error instanceof DOMException ? error.name : typeof error,
          domException: error instanceof DOMException,
          signalAborted: init?.signal?.aborted === true,
          sameAbortReason: init?.signal?.aborted === true && error === init.signal.reason });
      };
      const getReader = response.body.getReader.bind(response.body);
      Object.defineProperty(response.body, "getReader", { value: () => {
        const reader = getReader();
        const read = reader.read.bind(reader);
        reader.read = async () => {
          evidence.pending++;
          try {
            const part = await read();
            if (!part.done) evidence.bytes += part.value.byteLength;
            return part;
          } catch (error) {
            recordError("read", error);
            throw error;
          } finally { evidence.pending--; }
        };
        const cancel = reader.cancel.bind(reader);
        reader.cancel = async reason => {
          try { await cancel(reason); }
          catch (error) { recordError("cancel", error); throw error; }
        };
        return reader;
      } });
      return response;
    };
  });
}

/** Observe the owning generated session; preserve actual arguments and errors. */
export async function observeRenewalSession(page: Page) {
  await page.evaluate(() => {
    const session = window.__troveMedia.session()!;
    const evidence = window.__videoContractRenewSession = { events: [] as RenewalSessionEvent[], dropped: 0 };
    const errorName = (error: unknown): string => error && typeof error === "object" && "variant" in error
      ? String(error.variant) : error instanceof Error ? error.name : typeof error;
    const record = (stage: RenewalSessionEvent["stage"], report: BackendReport | null = null, thrown: string | null = null) => {
      if (evidence.events.length >= 64) { evidence.dropped++; return; }
      const state = session.snapshot();
      evidence.events.push({ stage, phase: state.phase, generation: state.generation.toString(),
        sequence: state.sequence.toString(), error: state.error?.variant ?? null, thrown,
        report: report ? { generation: report.generation.toString(), sequence: report.sequence.toString(),
          event: report.event.tag, error: report.event.tag === "Failed" ? report.event.error.variant ?? null : null,
          result: report.event.tag === "Closed" ? { firstError: report.event.result.firstError?.variant ?? null,
            cleanupErrors: report.event.result.cleanupErrors.map(error => error.variant ?? null),
            omittedCleanupErrors: report.event.result.omittedCleanupErrors } : null } : null });
    };
    const renew = session.renewSource.bind(session);
    session.renewSource = async options => {
      record("renew-start");
      try { await renew(options); record("renew-return"); }
      catch (error) { record("renew-throw", null, errorName(error)); throw error; }
    };
    const reportBackend = session.reportBackend.bind(session);
    session.reportBackend = report => {
      if (!["Failed", "Unsupported", "Closed"].includes(report.event.tag)) return reportBackend(report);
      try { reportBackend(report); record("backend-return", report); }
      catch (error) { record("backend-throw", report, errorName(error)); throw error; }
    };
  });
}

/** Numeric constructors allocate storage. Views over existing buffers do not. */
export async function observeByteAllocations(page: Page) {
  await page.addInitScript(() => {
    const evidence = window.__videoContractAllocations = { enabled: false, uint8: 0, arrayBuffer: 0, calls: 0 };
    window.Uint8Array = new Proxy(Uint8Array, { construct(target, args, newTarget) {
      if (evidence.enabled && typeof args[0] === "number") {
        evidence.uint8 = Math.max(evidence.uint8, args[0]); evidence.calls++;
      }
      // Observe, but do not prevent or replace the real allocation.
      return Reflect.construct(target, args, newTarget);
    } });
    window.ArrayBuffer = new Proxy(ArrayBuffer, { construct(target, args, newTarget) {
      if (evidence.enabled && typeof args[0] === "number") {
        evidence.arrayBuffer = Math.max(evidence.arrayBuffer, args[0]); evidence.calls++;
      }
      return Reflect.construct(target, args, newTarget);
    } });
  });
}

/** Install after boot and before opening media. Request replacement inside an
 * actual native remove call, while updating is true. Never change event dispatch.
 */
export async function observeRemoveWindow(page: Page) {
  await page.evaluate(async () => {
    const api = (await window.__troveMedia.ready).trove_ffi;
    const evidence: RemoveEvidence = window.__videoContractRemove = { armed: false, mode: "seek", triggered: false,
      generation: "", commandGeneration: "", retained: 0, updatingAtRequest: false, cancellationWhileRemoving: false,
      leaseLostWhileRemoving: false, abortsDuringRemove: 0, trustedUpdateend: false, trustedSourceclose: false,
      appendBeforeDrain: false, closeComplete: false, samples: [], dropped: 0 };
    let removing: SourceBuffer | null = null;
    let media: MediaSource | null = null;
    const attached = () => removing !== null && media !== null && media.readyState !== "closed";
    const sampleLease = (stage: string, event: Event | null = null, lease: RemoveLease | null = null) => {
      const view = window.__troveMedia.inspect();
      const state = window.__troveMedia.session()?.snapshot();
      // Neither call yields: compare resident bytes with the actual Rust state,
      // not the independently consumed state stream exposed by HostView.
      const retained = view.surface.video?.retainedBytes ?? 0;
      const belowRetained = retained < evidence.retained || Number(state?.budget.compressedBytes ?? 0n) < evidence.retained;
      const completionObserved = evidence.trustedUpdateend || evidence.trustedSourceclose;
      if (attached() && !completionObserved && belowRetained) evidence.leaseLostWhileRemoving = true;
      if (evidence.samples.length === 64) { evidence.dropped++; return; }
      evidence.samples.push({ stage, timeMs: performance.now(),
        event: event ? { type: event.type, trusted: event.isTrusted, phase: event.eventPhase } : null,
        phase: state?.phase ?? null, generation: state?.generation.toString() ?? null, sequence: state?.sequence.toString() ?? null,
        compressed: state?.budget.compressedBytes.toString() ?? null, resources: state?.budget.resources ?? null, retained,
        hostCompressed: view.budget?.compressed ?? null, hostGeneration: view.generation,
        updating: removing?.updating ?? null, mediaState: media?.readyState ?? null, attached: attached(), completionObserved,
        belowRetained, hostBelowRetained: retained < evidence.retained || Number(view.budget?.compressed ?? 0) < evidence.retained, lease });
    };
    const addSourceBuffer = MediaSource.prototype.addSourceBuffer;
    MediaSource.prototype.addSourceBuffer = function(mime) {
      const buffer = addSourceBuffer.call(this, mime);
      // Register before returning the buffer to production. A capture listener
      // added inside remove() need not precede an existing EventTarget listener.
      buffer.addEventListener("updateend", event => {
        if (buffer !== removing || evidence.trustedUpdateend || evidence.trustedSourceclose) return;
        sampleLease("updateend-first", event);
        if (event.isTrusted) evidence.trustedUpdateend = true;
      });
      this.addEventListener("sourceclose", event => {
        if (this !== media) return;
        sampleLease("sourceclose-first", event);
        if (event.isTrusted) evidence.trustedSourceclose = true;
      }, { once: true });
      return buffer;
    };
    const leases = new WeakMap<TroveMediaLease, RemoveLease>();
    let nextLease = 0;
    const reserveResource = api.TroveMediaSession.prototype.reserveResource;
    api.TroveMediaSession.prototype.reserveResource = function(this: TroveMediaSession, generation, kind, bytes, priority) {
      const instance = reserveResource.call(this, generation, kind, bytes, priority);
      // The public Namespace exposes the session factory, not a lease class.
      // Observe the actual returned instance and keep its identity and disposal.
      const dispose = instance.dispose;
      instance.dispose = function(this: TroveMediaLease) {
        if (!removing) return dispose.call(this);
        let lease = leases.get(this);
        if (!lease) {
          lease = { id: ++nextLease, bytes: null, generation: null, inspectionError: null };
          try { lease.bytes = this.reservedBytes().toString(); lease.generation = this.generation().toString(); }
          catch (error) { lease.inspectionError = error instanceof Error ? error.name : typeof error; }
          leases.set(this, lease);
        }
        // Follow old-generation leases through real disposal, including after the
        // completion listener. Replacement-parser copies cannot flood this window.
        if (lease.generation !== null && BigInt(lease.generation) > BigInt(evidence.generation)) return dispose.call(this);
        sampleLease("dispose-before", null, lease);
        let returned = false;
        try { const result = dispose.call(this); returned = true; return result; }
        finally { sampleLease(returned ? "dispose-return" : "dispose-throw", null, lease); }
      };
      return instance;
    };
    const remove = SourceBuffer.prototype.remove;
    SourceBuffer.prototype.remove = function(start, end) {
      if (!evidence.armed) return remove.call(this, start, end);
      evidence.armed = false;
      media = window.__videoContractObjects.media.find(source => Array.from(source.sourceBuffers).includes(this)) ?? null;
      removing = this;
      evidence.retained = window.__troveMedia.inspect().surface.video?.retainedBytes ?? 0;
      evidence.generation = window.__troveMedia.session()!.snapshot().generation.toString();
      sampleLease("remove-enter");
      // Keep the old registration position as evidence, not the drain boundary.
      this.addEventListener("updateend", event => {
        sampleLease("updateend-late", event);
      }, { once: true, capture: true });
      media?.addEventListener("sourceclose", event => {
        sampleLease("sourceclose-late", event);
      }, { once: true });
      remove.call(this, start, end);
      evidence.triggered = true;
      evidence.updatingAtRequest = this.updating;
      sampleLease("remove-return");
      if (evidence.mode === "close") {
        void window.__troveMedia.close().then(() => {
          evidence.closeComplete = window.__troveMedia.inspect().closeComplete;
          sampleLease("close-complete");
        });
      } else {
        const request = window.__troveMedia.session()!.command({ tag: "Seek", positionUs: 750_000n });
        evidence.commandGeneration = request.generation.toString();
      }
      sampleLease("command-return");
    };
    const abort = SourceBuffer.prototype.abort;
    SourceBuffer.prototype.abort = function() {
      if (this === removing && this.updating && !evidence.trustedUpdateend && !evidence.trustedSourceclose) {
        evidence.abortsDuringRemove++;
        sampleLease("buffer-abort");
      }
      return abort.call(this);
    };
    const abortController = AbortController.prototype.abort;
    AbortController.prototype.abort = function(reason?: unknown) {
      if (removing?.updating && attached() && !evidence.trustedUpdateend && !evidence.trustedSourceclose) {
        sampleLease("controller-abort");
        const generation = window.__troveMedia.session()?.snapshot().generation.toString();
        if (generation !== evidence.generation) evidence.cancellationWhileRemoving = true;
      }
      return abortController.call(this, reason);
    };
    const append = SourceBuffer.prototype.appendBuffer;
    SourceBuffer.prototype.appendBuffer = function(bytes) {
      if (attached() && !evidence.trustedUpdateend && !evidence.trustedSourceclose) evidence.appendBeforeDrain = true;
      if (removing) sampleLease("append");
      return append.call(this, bytes);
    };
  });
}
