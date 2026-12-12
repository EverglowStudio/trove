import type { MediaCloseResult, MediaError } from "@trove/media-ui/bindings";
import { expect, test } from "playwright/test";
import { bootWasm as boot } from "./library-support/browser.ts";

for (const scenario of [
  { name: "Failed.error", failed: "Backend", first: null, cleanup: [], omitted: 0, source: null,
    expectedFirst: "Backend", expectedCleanup: [], expectedOmitted: 0 },
  { name: "Closed.result.firstError", failed: null, first: "Worker", cleanup: [], omitted: 0, source: null,
    expectedFirst: "Worker", expectedCleanup: [], expectedOmitted: 0 },
  { name: "Closed empty report", failed: null, first: null, cleanup: [], omitted: 0, source: null,
    expectedFirst: null, expectedCleanup: [], expectedOmitted: 0 },
  { name: "Failed plus backend and source cleanup", failed: "Io", first: "Backend", cleanup: ["Worker"], omitted: 0, source: "Integrity",
    expectedFirst: "Io", expectedCleanup: ["Backend", "Worker", "Integrity"], expectedOmitted: 0 },
  { name: "same error at two independent boundaries", failed: null, first: "Io", cleanup: [], omitted: 0, source: "Io",
    expectedFirst: "Io", expectedCleanup: ["Io"], expectedOmitted: 0 },
  { name: "bounded cleanup and upstream omissions", failed: "Io", first: "Backend", cleanup: Array<MediaError["variant"]>(16).fill("Worker"), omitted: 2, source: "Integrity",
    expectedFirst: "Io", expectedCleanup: ["Backend", ...Array<MediaError["variant"]>(15).fill("Worker")], expectedOmitted: 4 },
] as const) {
  test(`actual WASM preserves declared classes in ${scenario.name} and returned DTOs`, async ({ page }) => {
    await boot(page);
    const result = await page.evaluate(async scenario => {
      const { ready, createSource } = window.__troveMedia;
      const api = await ready;
      const source = createSource(api, { file: new File([new Uint8Array(8)], "error-contract.bin") });
      let sourceCloses = 0;
      const sourceClose = source.callback.close.bind(source.callback);
      source.callback.close = async () => {
        sourceCloses++;
        await sourceClose();
        if (scenario.source) throw window.__troveMedia.mediaError("Injected source cleanup", scenario.source);
      };
      const session = api.TroveMediaSession.openSource(source.callback);
      const backend = session.attachBackend();
      const states = session.states();
      let acknowledged = false;
      const describe = (error: MediaError | null) => ({
        declared: error === null || error instanceof api.MediaError,
        variant: error?.variant ?? null,
      });
      const describeResult = (report: MediaCloseResult) => ({ firstError: describe(report.firstError),
        cleanupErrors: report.cleanupErrors.map(describe), omittedCleanupErrors: report.omittedCleanupErrors });
      try {
        const initial = await backend.next();
        if (initial.done) throw new Error("The real Rust backend stream ended before opening");
        await states.next();
        let failedState: (ReturnType<typeof describe> & { phase: string }) | null = null;
        if (scenario.failed) {
          // A negative FFI contract, not decoder or playback success evidence.
          session.reportBackend({ sequence: initial.value.sequence, generation: initial.value.generation,
            event: { tag: "Failed", error: window.__troveMedia.mediaError("Injected backend failure", scenario.failed) } });
          const update = await states.next();
          if (update.done) throw new Error("The real Rust state stream ended before failure");
          failedState = { phase: update.value.phase, ...describe(update.value.error) };
        }
        const request = session.command({ tag: "Close" });
        const closing = await backend.next();
        if (closing.done || closing.value.target.intent !== "Closed" || closing.value.sequence !== request.sequence
            || closing.value.generation !== request.generation) throw new Error("Missing terminal backend Close");
        const payload: MediaCloseResult = {
          firstError: scenario.first ? window.__troveMedia.mediaError("Injected backend cleanup", scenario.first) : null,
          cleanupErrors: scenario.cleanup.map(variant => window.__troveMedia.mediaError("Injected later cleanup", variant)),
          omittedCleanupErrors: scenario.omitted,
        };
        session.reportBackend({ sequence: request.sequence, generation: request.generation,
          event: { tag: "Closed", result: payload } });
        acknowledged = true;
        // Re-observing an accepted Closed cannot append its errors a second time.
        session.reportBackend({ sequence: request.sequence, generation: request.generation,
          event: { tag: "Closed", result: payload } });
        const cancelled = new AbortController();
        cancelled.abort();
        const reports = await Promise.all([session.close({ signal: cancelled.signal }), session.close()]);
        const repeated = await session.close();
        const snapshot = session.snapshot();
        const terminal = await states.next();
        if (terminal.done) throw new Error("The real Rust state stream omitted its terminal value");
        if (!snapshot.closeResult || !terminal.value.closeResult) throw new Error("Rust omitted the retained close result");
        return { failedState, reports: reports.map(describeResult), repeated: describeResult(repeated), phase: snapshot.phase,
          stateError: describe(snapshot.error), closeResult: describeResult(snapshot.closeResult),
          streamError: describe(terminal.value.error), streamCloseResult: describeResult(terminal.value.closeResult),
          resources: snapshot.budget.resources, compressed: String(snapshot.budget.compressedBytes),
          decoded: String(snapshot.budget.decodedBytes), inFlight: snapshot.budget.inFlight,
          sourceClosed: source.counters.closed, sourceCloses };
      } finally {
        // Release the real backend even when a negative conversion assertion fails.
        if (!acknowledged) {
          const request = session.command({ tag: "Close" });
          session.reportBackend({ sequence: request.sequence, generation: request.generation,
            event: { tag: "Closed", result: { firstError: null, cleanupErrors: [], omittedCleanupErrors: 0 } } });
        }
        try {
          const report = await session.close();
          if (report.cleanupErrors.length > 16) throw new Error("Close cleanup exceeded its bound");
        } finally {
          try { await Promise.all([backend.cancel(), states.cancel()]); }
          finally { window.__troveMedia.releaseReference(session); }
        }
      }
    }, scenario);
    const error = { declared: true, variant: scenario.expectedFirst };
    const report = { firstError: error, cleanupErrors: scenario.expectedCleanup.map(variant => ({ declared: true, variant })),
      omittedCleanupErrors: scenario.expectedOmitted };
    expect(result).toEqual({ failedState: scenario.failed ? { phase: "Failed", declared: true, variant: scenario.failed } : null,
      reports: [report, report], repeated: report, phase: "Closed", stateError: error, closeResult: report,
      streamError: error, streamCloseResult: report, resources: 0, compressed: "0", decoded: "0", inFlight: 0,
      sourceClosed: true, sourceCloses: 1 });
  });
}
