import { boot, closeVideo, expect, observeObjects, openChannel, sameVideo, test, videoSample } from "./video-fixtures.ts";
import { observeByteAllocations, observeRemoveWindow, observeRenewBody, observeRenewalSession } from "./video-review-fixtures.ts";

test("close during a real renewal body read is cancellation, not Integrity", async ({ page, videoServer }, info) => {
  await observeObjects(page);
  await observeRenewBody(page);
  await boot(page);
  await openChannel(page, videoServer.select("video-1080p"));
  await observeRenewalSession(page);
  const first = videoServer.rows.length;
  videoServer.renewBody("blocked"); videoServer.expire();
  try {
    await page.evaluate(() => window.__troveMedia.session()!.command({ tag: "Seek", positionUs: 3_200_000n }));
    await expect.poll(() => page.evaluate(() => window.__videoContractRenewBody)).toMatchObject({ headers: 1, bytes: 1, pending: 1 });
    expect(videoServer.rows.slice(first).some(row => row.method === "POST" && row.status === 200 && row.headersSent && row.bytes === 1)).toBe(true);
    await closeVideo(page);
    await expect.poll(() => videoServer.rows.slice(first).some(row => row.method === "POST" && row.disconnected)).toBe(true);
    expect(await page.evaluate(() => window.__videoContractRenewBody.pending)).toBe(0);
    expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBeNull();
  } finally {
    await info.attach("renewal-body-cancellation.json", { body: JSON.stringify({ rows: videoServer.rows.slice(first),
      reader: await page.evaluate(() => window.__videoContractRenewBody),
      session: await page.evaluate(() => window.__videoContractRenewSession),
      close: await page.evaluate(() => window.__troveMedia.inspect()) }, null, 2), contentType: "application/json" });
    videoServer.release();
  }
});

for (const mode of ["disconnect", "utf8", "json"] as const) {
  test(`real renewal body ${mode} retains its error through close`, async ({ page, videoServer }, info) => {
    await observeObjects(page);
    await observeRenewBody(page);
    await boot(page);
    await openChannel(page, videoServer.select("video-1080p"));
    await observeRenewalSession(page);
    const first = videoServer.rows.length;
    videoServer.renewBody(mode); videoServer.expire();
    const error = mode === "disconnect" ? "Io" : "Integrity";
    try {
      await page.evaluate(() => window.__troveMedia.session()!.command({ tag: "Seek", positionUs: 3_200_000n }));
      if (mode === "disconnect") {
        await expect.poll(() => page.evaluate(() => window.__videoContractRenewBody)).toMatchObject({ headers: 1, bytes: 1, pending: 1 });
        videoServer.release();
      }
      await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Failed");
      expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().error?.variant)).toBe(error);
      await closeVideo(page);
      expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBe(error);
    } finally {
      await info.attach("renewal-body-failure.json", { body: JSON.stringify({ mode, error, rows: videoServer.rows.slice(first),
        reader: await page.evaluate(() => window.__videoContractRenewBody),
        session: await page.evaluate(() => window.__videoContractRenewSession),
        state: await page.evaluate(() => {
          const state = window.__troveMedia.session()?.snapshot();
          return state ? { phase: state.phase, generation: state.generation.toString(), sequence: state.sequence.toString(),
            error: state.error?.variant ?? null, seekUs: state.desired.seekUs?.toString() ?? null } : null;
        }),
        close: await page.evaluate(() => window.__troveMedia.inspect()) }, null, 2), contentType: "application/json" });
      videoServer.release();
    }
  });
}

test("a real extended-size 64 MiB moov is refused before parser byte allocation", async ({ page, videoServer }, info) => {
  await observeObjects(page);
  await observeByteAllocations(page);
  await boot(page);
  const channel = videoServer.largeMoov();
  const first = videoServer.rows.length;
  await page.evaluate(async channel => {
    window.__videoContractAllocations.enabled = true;
    await window.__troveMedia.open({ videoChannel: channel }, "m07-large-moov", document.querySelector<HTMLElement>(".native-surface")!);
  }, channel);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Failed");
  expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().error?.variant)).toBe("Busy");
  const allocations = await page.evaluate(() => window.__videoContractAllocations);
  expect(allocations.calls).toBeGreaterThan(0);
  expect(allocations.uint8).toBeLessThanOrEqual(1_048_576);
  expect(allocations.arrayBuffer).toBeLessThanOrEqual(1_048_576);
  const rows = videoServer.rows.slice(first).filter(row => row.status === 206);
  const movieOffset = videoSample("video-1080p").bytes;
  expect(rows.some(row => row.range === `bytes=${movieOffset}-${movieOffset + 15}`)).toBe(true);
  expect(rows.every(row => Number(/^bytes=\d+-(\d+)$/.exec(row.range)![1]) < movieOffset + 16)).toBe(true);
  expect(rows.reduce((sum, row) => sum + row.bytes, 0)).toBeLessThan(1_048_576);
  await info.attach("large-moov-admission.json", { body: JSON.stringify({ channel, movieOffset, allocations, rows,
    construction: "media fixture media offsets unchanged; original moov replaced with free and moved to extended tail moov with 64 MiB free child",
    measurement: "actual JS numeric Uint8Array/ArrayBuffer constructor requests; excludes native, Wasm, GPU and total heap" }, null, 2), contentType: "application/json" });
  await closeVideo(page);
  expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBe("Busy");
});

for (const scenario of ["clear-seek", "evict-seek", "clear-close"] as const) {
  test(`${scenario} in a real native remove window drains before reuse/release`, async ({ page, videoServer }, info) => {
    const errors: string[] = [];
    page.on("pageerror", error => errors.push(error.message));
    await observeObjects(page);
    await boot(page);
    await observeRemoveWindow(page);
    try {
      await openChannel(page, videoServer.select("video-1080p"));
      expect(await page.evaluate(() => window.__troveMedia.inspect().surface.video?.retainedBytes ?? 0)).toBeGreaterThan(0);
      await page.evaluate(scenario => {
        window.__videoContractRemove.mode = scenario === "clear-close" ? "close" : "seek";
        window.__videoContractRemove.armed = true;
        window.__troveMedia.session()!.command(scenario === "evict-seek" ? { tag: "Play" }
          : { tag: "Seek", positionUs: 3_250_000n });
      }, scenario);
      await expect.poll(() => page.evaluate(() => window.__videoContractRemove.triggered)).toBe(true);
      if (scenario === "clear-close") {
        await expect.poll(() => page.evaluate(() => window.__videoContractRemove.closeComplete)).toBe(true);
        await closeVideo(page);
      } else {
        await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().surface.video?.lastSeek?.target)).toBe(0.75);
        const state = await page.evaluate(() => window.__troveMedia.session()!.snapshot());
        expect(state.generation.toString()).toBe(await page.evaluate(() => window.__videoContractRemove.commandGeneration));
        expect(["Failed", "Unsupported", "Seeking"]).not.toContain(state.phase);
        const pts = videoSample("video-1080p").actual.pts_seconds.filter(pts => pts <= 0.750001).at(-1)!;
        expect(Math.abs(await page.evaluate(() => window.__troveMedia.inspect().surface.video!.lastSeek!.pts) - pts)).toBeLessThanOrEqual(0.002);
        await sameVideo(page);
        await closeVideo(page);
      }
      const evidence = await page.evaluate(() => window.__videoContractRemove);
      expect(evidence.updatingAtRequest).toBe(true);
      if (scenario !== "clear-close") expect(evidence.cancellationWhileRemoving).toBe(true);
      expect(evidence.trustedUpdateend || evidence.trustedSourceclose).toBe(true);
      expect(evidence.retained).toBeGreaterThan(0);
      expect(evidence.leaseLostWhileRemoving).toBe(false);
      expect(evidence.abortsDuringRemove).toBe(0);
      expect(evidence.appendBeforeDrain).toBe(false);
      expect(errors).toEqual([]);
      expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBeNull();
    } finally {
      await info.attach("native-remove-drain.json", { body: JSON.stringify({ scenario, errors,
        evidence: await page.evaluate(() => window.__videoContractRemove),
        close: await page.evaluate(() => window.__troveMedia.inspect()) }, null, 2), contentType: "application/json" });
    }
  });
}
