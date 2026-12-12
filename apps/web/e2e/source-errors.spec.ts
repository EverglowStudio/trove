import type { MediaCloseResult } from "@trove/media-ui/bindings";
import { expect, test } from "playwright/test";
import { bootWasm as boot } from "./library-support/browser.ts";

const cases = [
  { name: "File rejection without cancellation", cancel: false, reject: true, short: false, error: "Io" },
  { name: "File rejection after cancellation", cancel: true, reject: true, short: false, error: "Io" },
  { name: "File integrity failure after cancellation", cancel: true, reject: false, short: true, error: "Integrity" },
  { name: "successful File drain after cancellation", cancel: true, reject: false, short: false, error: null },
];

for (const scenario of cases) {
  test(`${scenario.name} retains the real Rust close result`, async ({ page }) => {
    await boot(page);
    const result = await page.evaluate(async scenario => {
      const { ready, createSource } = window.__troveMedia;
      const api = await ready;
      let enterRead: () => void = () => {};
      let releaseRead: () => void = () => {};
      const entered = new Promise<void>(resolve => { enterRead = resolve; });
      const gate = new Promise<void>(resolve => { releaseRead = resolve; });

      // Deterministic fault injection is confined to the browser File boundary.
      // The source adapter, cancellation token, reservation, waiter and close
      // below are the actual application and generated Rust implementations.
      class GatedBlob extends Blob {
        override async arrayBuffer(): Promise<ArrayBuffer> {
          enterRead();
          await gate;
          if (scenario.reject) throw new DOMException("Injected File read failure", "NotReadableError");
          if (scenario.short) return new ArrayBuffer(0);
          return super.arrayBuffer();
        }
      }
      class GatedFile extends File {
        override slice(start?: number, end?: number, contentType?: string): Blob {
          return new GatedBlob([super.slice(start, end, contentType)]);
        }
      }
      const source = createSource(api, { file: new GatedFile([new Uint8Array(64)], "drain.bin") });
      const session = api.TroveMediaSession.openSource(source.callback);
      const task = session.readAt(session.snapshot().generation, 0n, 64, "Visible");
      const variant = (error: unknown) => {
        if (!(error instanceof api.MediaError)) throw error;
        return error.variant;
      };
      const describe = (report: MediaCloseResult) => ({
        firstError: report.firstError === null ? null : variant(report.firstError),
        cleanupErrors: report.cleanupErrors.map(variant), omittedCleanupErrors: report.omittedCleanupErrors,
      });
      const read = task.wait().then(buffer => { window.__troveMedia.releaseReference(buffer); return null; }, variant);
      let close: Promise<ReturnType<typeof describe>> | null = null;
      let closeSettled = false;
      let waiting = { phase: "", resources: 0, activeReads: 0, closeSettled: false };
      try {
        await entered;
        if (scenario.cancel) {
          session.command({ tag: "Close" });
          close = session.close().then(describe).then(value => { closeSettled = true; return value; });
          const state = session.snapshot();
          waiting = { phase: state.phase, resources: state.budget.resources,
            activeReads: source.counters.activeReads, closeSettled };
        }
        releaseRead();
        const readError = await read;
        close ??= session.close().then(describe);
        const closeResult = await close;
        const repeatedCloseResult = await session.close().then(describe);
        const state = session.snapshot();
        if (!state.closeResult) throw new Error("Rust omitted its retained close report");
        return { waiting, readError, closeResult, repeatedCloseResult, snapshotCloseResult: describe(state.closeResult), phase: state.phase,
          compressed: state.budget.compressedBytes.toString(), resources: state.budget.resources,
          inFlight: state.budget.inFlight, sourceClosed: source.counters.closed,
          activeReads: source.counters.activeReads };
      } finally {
        releaseRead();
        try { await read; describe(await session.close()); }
        finally { window.__troveMedia.releaseReference(task); window.__troveMedia.releaseReference(session); }
      }
    }, scenario);
    if (scenario.cancel) {
      expect(result.waiting).toMatchObject({ phase: "Closing", activeReads: 1, closeSettled: false });
      expect(result.waiting.resources).toBeGreaterThan(0);
    }
    expect(result.readError).toBe(scenario.error ?? "Cancelled");
    const report = { firstError: scenario.error, cleanupErrors: [], omittedCleanupErrors: 0 };
    expect(result.closeResult).toEqual(report);
    expect(result.repeatedCloseResult).toEqual(report);
    expect(result.snapshotCloseResult).toEqual(report);
    expect(result).toMatchObject({ phase: "Closed", compressed: "0", resources: 0, inFlight: 0,
      sourceClosed: true, activeReads: 0 });
  });
}
