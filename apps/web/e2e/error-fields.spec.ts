import { boot, expect, test } from "./fixtures.ts";

for (const scenario of [
  { name: "Failed.error", failed: true, error: "Backend" },
  { name: "Closed.error", failed: false, error: "Worker" },
  { name: "Closed null", failed: false, error: null },
]) {
  test(`actual WASM preserves declared classes in ${scenario.name} and returned DTOs`, async ({ page }) => {
    await boot(page);
    const result = await page.evaluate(async scenario => {
      const { ready, createSource } = window.__troveMedia;
      const api = (await ready).trove_ffi;
      const source = createSource(api, { file: new File([new Uint8Array(8)], "error-contract.bin") });
      const session = api.TroveMediaSession.openSource(source.callback);
      const backend = session.attachBackend();
      const states = session.states();
      let acknowledged = false;
      const describe = (error: InstanceType<typeof api.MediaError> | null) => ({
        declared: error === null || error instanceof api.MediaError,
        variant: error?.variant ?? null,
      });
      const close = () => session.close().then(() => null, (error: unknown) => {
        if (!(error instanceof api.MediaError)) throw error;
        return error.variant;
      });
      try {
        const initial = await backend.next();
        if (initial.done) throw new Error("The real Rust backend stream ended before opening");
        await states.next();
        let failedState: (ReturnType<typeof describe> & { phase: string }) | null = null;
        if (scenario.failed) {
          // A negative FFI contract, not decoder or playback success evidence.
          session.reportBackend({ sequence: initial.value.sequence, generation: initial.value.generation,
            event: { tag: "Failed", error: new api.MediaError("Injected backend failure", scenario.error) } });
          const update = await states.next();
          if (update.done) throw new Error("The real Rust state stream ended before failure");
          failedState = { phase: update.value.phase, ...describe(update.value.error) };
        }
        const request = session.command({ tag: "Close" });
        session.reportBackend({ sequence: request.sequence, generation: request.generation,
          event: { tag: "Closed", error: !scenario.failed && scenario.error
            ? new api.MediaError("Injected cleanup failure", scenario.error) : null } });
        acknowledged = true;
        const thrown = await close();
        const repeated = await close();
        const snapshot = session.snapshot();
        const terminal = await states.next();
        if (terminal.done) throw new Error("The real Rust state stream omitted its terminal value");
        if (!snapshot.closeResult || !terminal.value.closeResult) throw new Error("Rust omitted the retained close result");
        return { failedState, thrown, repeated, phase: snapshot.phase,
          stateError: describe(snapshot.error), closeError: describe(snapshot.closeResult.error),
          streamError: describe(terminal.value.error), streamCloseError: describe(terminal.value.closeResult.error),
          resources: snapshot.budget.resources, sourceClosed: source.counters.closed };
      } finally {
        // Even the old runtime's pre-Rust conversion failure must release the
        // attached backend, so a failing contract cannot deadlock source close.
        if (!acknowledged) {
          const request = session.command({ tag: "Close" });
          session.reportBackend({ sequence: request.sequence, generation: request.generation,
            event: { tag: "Closed", error: null } });
        }
        try { await close(); }
        finally {
          try { await Promise.all([backend.cancel(), states.cancel()]); }
          finally { session.dispose(); }
        }
      }
    }, scenario);
    const error = { declared: true, variant: scenario.error };
    expect(result).toMatchObject({ thrown: scenario.error, repeated: scenario.error, phase: "Closed",
      stateError: error, closeError: error, streamError: error, streamCloseError: error,
      resources: 0, sourceClosed: true });
    expect(result.failedState).toEqual(scenario.failed ? { phase: "Failed", ...error } : null);
  });
}
