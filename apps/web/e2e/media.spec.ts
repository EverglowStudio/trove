import { visibleRgbImage } from "./image-product.ts";
import { boot, closed, expect, remote, sample, test } from "./fixtures.ts";

test("actual WASM opens an immutable image, closes, and reopens without retained resources", async ({ page }, info) => {
  const errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  await boot(page);
  const image = sample("image-rgb");
  for (let iteration = 0; iteration < 3; iteration++) {
    await page.getByLabel("Choose media files").setInputFiles(image.path);
    await visibleRgbImage(page);
    const result = await page.evaluate(() => {
      const session = window.__troveMedia.session()!;
      const descriptor = session.snapshot().source;
      return { identity: descriptor.identity, representation: descriptor.representation, source: window.__troveMedia.inspect().source };
    });
    expect(result.identity.tag).toBe("Versioned");
    expect(result.representation).toEqual({ tag: "Original" });
    expect(result.source!.reads).toBeGreaterThan(0);
    expect(result.source!.maxRead).toBeLessThanOrEqual(262_144);
    if (!iteration) await page.screenshot({ path: info.outputPath("image-desktop.png"), fullPage: true });
    await page.getByRole("button", { name: "Close", exact: true }).click();
    await closed(page);
  }
  expect(errors).toEqual([]);
});

test("video reports actual playback/seek events and rejects old generations and sequences", async ({ page }, info) => {
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles(sample("video-1080p").path);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Playing");
  await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().presentedReports))).toBeGreaterThan(0);
  await page.getByRole("button", { name: "Pause", exact: true }).click();
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Paused");
  const stale = await page.evaluate(async () => {
    const api = (await window.__troveMedia.ready).trove_ffi;
    const session = window.__troveMedia.session()!;
    const oldElement = document.querySelector("video")!;
    const old = session.command({ tag: "Seek", positionUs: 500_000n });
    const current = session.command({ tag: "Seek", positionUs: 1_500_000n });
    const before = session.snapshot().observedPositionUs;
    let rejected = "";
    try { session.reportBackend({ sequence: old.sequence, generation: old.generation, event: { tag: "Seeked", positionUs: 500_000n } }); }
    catch (error) { if (!(error instanceof api.MediaError)) throw error; rejected = error.variant ?? ""; }
    // Deliberately inject a negative stale platform event; it must not become success evidence.
    oldElement.dispatchEvent(new Event("seeked"));
    return { rejected, advanced: current.generation > old.generation, unchanged: session.snapshot().observedPositionUs === before };
  });
  expect(stale).toEqual({ rejected: "Stale", advanced: true, unchanged: true });
  await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().observedPositionUs))).toBeGreaterThanOrEqual(1_250_000);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
  const sequence = await page.evaluate(async () => {
    const api = (await window.__troveMedia.ready).trove_ffi;
    const session = window.__troveMedia.session()!;
    const old = session.command({ tag: "Pause" });
    session.command({ tag: "Pause" });
    try { session.reportBackend({ sequence: old.sequence, generation: old.generation, event: { tag: "Playback", phase: "Playing", positionUs: 5_000_000n, rate: 1 } }); return "accepted"; }
    catch (error) { if (!(error instanceof api.MediaError)) throw error; return error.variant; }
  });
  expect(sequence).toBe("Stale");
  await page.screenshot({ path: info.outputPath("video-desktop.png"), fullPage: true });
  const closeResults = await page.evaluate(async () => {
    const session = window.__troveMedia.session()!;
    const reports = await Promise.all([session.close(), session.close()]);
    reports.push(await session.close());
    reports.push(session.snapshot().closeResult!);
    // The Rust report above does not by itself close the host's observer handles.
    await window.__troveMedia.close();
    return reports;
  });
  expect(closeResults).toEqual(Array.from({ length: 4 }, () => ({ firstError: null, cleanupErrors: [], omittedCleanupErrors: 0 })));
  await closed(page);
});

test("real HTTP ranges keep their version and image reservations until surface disposal", async ({ page, rangeServer }, info) => {
  await boot(page);
  const first = rangeServer.requests.length;
  await remote(page, "image");
  await visibleRgbImage(page);
  const image = sample("image-rgb");
  const rows = rangeServer.requests.slice(first);
  expect(rows.length).toBeGreaterThanOrEqual(2);
  for (const row of rows) {
    expect(row.ifMatch).toBe(image.etag);
    expect(row.status).toBe(206);
    expect(row.range).toMatch(/^bytes=\d+-\d+$/);
    expect(row.bytes).toBeGreaterThan(0);
    expect(row.bytes).toBeLessThanOrEqual(262_144);
  }
  const retained = await page.evaluate(() => window.__troveMedia.inspect().budget!);
  // The real image pipeline input owner retains assembly/decoder copies and transient FFI
  // headroom. No additional compressed read buffer survives a submitted still.
  expect(BigInt(retained.compressed)).toBe(3n * BigInt(image.bytes) + 2n * 1024n * 1024n);
  expect(BigInt(retained.decoded)).toBeGreaterThan(0n);
  expect(retained.resources).toBeGreaterThan(0);
  await info.attach("http-range-contract.json", { body: JSON.stringify(rows, null, 2), contentType: "application/json" });
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
});

for (const endpoint of ["changed", "wrong-range", "redirect"]) {
  test(`HTTP ${endpoint} fails without using a different version or following redirects`, async ({ page, rangeServer }) => {
    await boot(page);
    const first = rangeServer.requests.length;
    await remote(page, endpoint);
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Failed");
    expect(rangeServer.requests.slice(first).some(row => row.path.endsWith("/redirected"))).toBe(false);
    await expect(page.locator(".native-surface canvas, .native-surface video")).toHaveCount(0);
    await page.getByRole("button", { name: "Close", exact: true }).click();
    await closed(page);
    expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).not.toBeNull();
  });
}

test("close cancels and drains an outstanding Range request", async ({ page, rangeServer }) => {
  await boot(page);
  const first = rangeServer.requests.length;
  await remote(page, "slow");
  await expect.poll(() => rangeServer.requests.length).toBeGreaterThan(first);
  expect(await page.evaluate(() => window.__troveMedia.inspect().source!.activeReads)).toBeGreaterThan(0);
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
  rangeServer.release();
  expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBeNull();
});

test("corrupt input exposes a Rust failure and a 320px viewport remains usable", async ({ page }, info) => {
  await page.setViewportSize({ width: 320, height: 740 });
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles({ name: "broken.png", mimeType: "image/png", buffer: Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]) });
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Failed");
  expect(await page.evaluate(async () => {
    const api = (await window.__troveMedia.ready).trove_ffi;
    const error = window.__troveMedia.inspect().image!.error;
    return { declared: error instanceof api.MediaError, variant: error?.variant };
  })).toEqual({ declared: true, variant: "Integrity" });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
  expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBe("Integrity");
  await page.getByLabel("Choose media files").setInputFiles(sample("image-rgb").path);
  await visibleRgbImage(page);
  await page.screenshot({ path: info.outputPath("image-320px.png"), fullPage: true });
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
});
