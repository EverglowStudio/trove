import { expect, test } from "playwright/test";
import { bootWasm } from "./library-support/browser.ts";

test("WASM writes only the borrowed view and preserves destinations on failure", async ({ page }) => {
  await bootWasm(page);
  const result = await page.evaluate(async () => {
    const { ready, createSource, releaseReference, UniffiError } = window.__troveMedia;
    const api = await ready;
    const source = createSource(api, { file: new File([new Uint8Array([1, 2, 3, 4])], "read.bin") });
    const session = api.TroveMediaSession.openSource(source.callback);
    const task = session.readAt(session.snapshot().generation, 0n, 4, "Visible");
    try {
      const buffer = await task.wait();
      try {
        const target = new Uint8Array(6).fill(42);
        const view = target.subarray(1, 5);
        const rejection = (action: () => void) => {
          try { action(); }
          catch (error) {
            if (error instanceof api.MediaError) return error.variant;
            if (error instanceof UniffiError) return error.errorName;
            throw error;
          }
          throw new Error("Unexpected successful copy");
        };
        const invalid = [0, 3, 5].map(n => rejection(() => buffer.copyInto(target.subarray(0, n))));
        const shared = new Uint8Array(new SharedArrayBuffer(4)).fill(42);
        const sharedError = rejection(() => {
          // @ts-expect-error Both the public signature and runtime reject shared backing.
          buffer.copyInto(shared);
        });
        const detached = new Uint8Array(4);
        structuredClone(detached, { transfer: [detached.buffer] });
        const detachedError = rejection(() => buffer.copyInto(detached));
        const before = [...target];
        buffer.copyInto(view);
        const first = [...target];
        view.fill(0);
        buffer.copyInto(view);
        const second = [...target];
        session.command({ tag: "Close" });
        view.fill(42);
        const closed = rejection(() => buffer.copyInto(view));
        return { invalid, sharedError, shared: [...shared], detachedError, before, first, second, closed, after: [...target] };
      } finally { releaseReference(buffer); }
    } finally {
      releaseReference(task);
      try {
        const report = await session.close();
        if (report.firstError) throw report.firstError;
        if (session.snapshot().budget.resources !== 0) throw new Error("Read was not drained");
      } finally { releaseReference(session); }
    }
  });
  const unchanged = Array(6).fill(42);
  const copied = [42, 1, 2, 3, 4, 42];
  expect(result).toEqual({ invalid: Array(3).fill("InvalidInput"), sharedError: "UniffiBytesType",
    shared: Array(4).fill(42), detachedError: "UniffiBytesType", before: unchanged, first: copied,
    second: copied, closed: "Closed", after: unchanged });
});
