import type { BackendReport } from "@trove/media-ui/bindings";
import { boot, closed, expect, sample, test } from "./fixtures.ts";

test("fulfilled media close retains first and cleanup errors before the host UI projection", async ({ page }) => {
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles(sample("video-1080p").path);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
  const result = await page.evaluate(async () => {
    const api = await window.__troveMedia.ready;
    const session = window.__troveMedia.session()!;
    const request = session.command({ tag: "Pause" });
    session.reportBackend({ sequence: request.sequence, generation: request.generation,
      event: { tag: "Failed", error: window.__troveMedia.mediaError("Injected primary failure", "Io") } });
    const reportBackend = session.reportBackend.bind(session);
    let acknowledgements = 0;
    let injections = 0;
    session.reportBackend = report => {
      if (report.event.tag === "Closed") {
        acknowledgements++;
        // Inject only the cleanup payload; Rust, the backend and source still drain.
        if (report.event.result.firstError === null && report.event.result.cleanupErrors.length === 0
          && report.event.result.omittedCleanupErrors === 0) {
          injections++;
          report = { ...report, event: { tag: "Closed", result: {
            firstError: window.__troveMedia.mediaError("Injected cleanup failure", "Backend"),
            cleanupErrors: [window.__troveMedia.mediaError("Injected later cleanup", "Worker")], omittedCleanupErrors: 0,
          } } };
        }
      }
      reportBackend(report);
    };
    await window.__troveMedia.close();
    const first = window.__troveMedia.inspect().sourceCloseResult!;
    await window.__troveMedia.close();
    const repeated = window.__troveMedia.inspect().sourceCloseResult!;
    const describe = (error: unknown) => {
      if (error === null) return null;
      if (!(error instanceof api.MediaError)) throw error;
      return error.variant;
    };
    return { firstError: describe(first.firstError), cleanupErrors: first.cleanupErrors.map(describe),
      omittedCleanupErrors: first.omittedCleanupErrors, mediaFirstError: describe(first.media!.firstError),
      mediaCleanupErrors: first.media!.cleanupErrors.map(describe), complete: first.complete,
      acknowledged: first.backend!.acknowledged, acknowledgementError: first.backend!.acknowledgementError,
      sameReceipt: first === repeated, acknowledgements, injections };
  });
  expect(result).toEqual({ firstError: "Io", cleanupErrors: ["Backend", "Worker"], omittedCleanupErrors: 0,
    mediaFirstError: "Io", mediaCleanupErrors: ["Backend", "Worker"], complete: true,
    acknowledged: true, acknowledgementError: null, sameReceipt: true, acknowledgements: 1, injections: 1 });
  await expect(page.getByRole("alert")).toContainText("The media could not be read.");
  await closed(page);
});

test("final Closed ACK rejection remains incomplete and is not swallowed as a stale event", async ({ page }) => {
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles(sample("video-1080p").path);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
  const result = await page.evaluate(async () => {
    const api = await window.__troveMedia.ready;
    const session = window.__troveMedia.session()!;
    const reportBackend = session.reportBackend.bind(session);
    const close = session.close.bind(session);
    const blocked: { report: BackendReport | null; acknowledgements: number; waiters: number } = {
      report: null, acknowledgements: 0, waiters: 0,
    };
    session.close = options => { blocked.waiters++; return close(options); };
    session.reportBackend = report => {
      if (report.event.tag !== "Closed") return reportBackend(report);
      blocked.report = report;
      blocked.acknowledgements++;
      throw window.__troveMedia.mediaError("Injected final ACK rejection", "Stale");
    };
    try {
      await window.__troveMedia.close();
      const first = window.__troveMedia.inspect().sourceCloseResult!;
      await window.__troveMedia.close();
      const current = window.__troveMedia.inspect();
      const error = first.backend!.acknowledgementError;
      return { complete: first.complete, hostComplete: current.closeComplete, media: first.media,
        drained: first.backend!.drained, acknowledged: first.backend!.acknowledged,
        report: first.backend!.result, declared: error instanceof api.MediaError,
        acknowledgementError: error instanceof api.MediaError ? error.variant : null,
        sameError: first.firstError === error, cleanupErrors: first.cleanupErrors,
        sameReceipt: current.sourceCloseResult === first, retainedOwner: window.__troveMedia.session() === session,
        phase: session.snapshot().phase, sourceClosed: current.source!.closed,
        acknowledgements: blocked.acknowledgements, waiters: blocked.waiters };
    } finally {
      // Explicitly release this negative fixture's real Rust owner. This does
      // not change the retained rejected-ACK receipt into successful host close.
      session.reportBackend = reportBackend;
      session.close = close;
      if (blocked.report) reportBackend(blocked.report);
      const final = await close();
      if (final.firstError !== null || final.cleanupErrors.length || final.omittedCleanupErrors) {
        throw new Error("Negative ACK fixture cleanup returned an unexpected media failure");
      }
      window.__troveMedia.releaseReference(session);
    }
  });
  expect(result).toEqual({ complete: false, hostComplete: false, media: null, drained: true, acknowledged: false,
    report: { firstError: null, cleanupErrors: [], omittedCleanupErrors: 0 }, declared: true,
    acknowledgementError: "Stale", sameError: true, cleanupErrors: [], sameReceipt: true,
    retainedOwner: true, phase: "Closing", sourceClosed: false, acknowledgements: 1, waiters: 0 });
});
