import { expect, test as base } from "playwright/test";
import { bootLibrary, closeLibrary } from "./library-support/browser.ts";
import { libraryHttp } from "./library-support/http.ts";
import { changeRoiSource, openRoiOriginal, requestRoi, roiInput, setRoiView } from "./library-support/roi.ts";
import type { RoiInput } from "./library-support/roi.ts";

const test = base.extend<{ input: RoiInput; http: Awaited<ReturnType<typeof libraryHttp>> }>({
  input: async ({}, use) => { await use(roiInput()); },
  http: async ({ input }, use) => {
    const boundary = await libraryHttp(input.url);
    try { await use(boundary); } finally { await boundary.close(); }
  },
});
test.describe.configure({ mode: "serial" });
test.use({ trace: "off", screenshot: "off", video: "off", deviceScaleFactor: 2, viewport: { width: 1800, height: 1500 } });
test.afterEach(async ({ page }) => { await page.evaluate(async () => { await window.__troveLibrary?.close(); }); });

test("M13 real giant TIFF Preview, two native ROI outputs, reuse and return to original", async ({ page, input }) => {
  // Six real control operations plus startup/owned cleanup; product deadlines stay unchanged.
  test.setTimeout(6 * 240_000 + 60_000);
  await bootLibrary(page, input);
  await openRoiOriginal(page, input.giant, true);
  const selection = await page.evaluate(() => window.__troveLibrary.inspect().image!.snapshot.selectionId);
  const first = await requestRoi(page, input.giant.views[0]);
  const second = await requestRoi(page, input.giant.views[1]);
  expect(second.info.sourceRegion).not.toEqual(first.info.sourceRegion);
  expect(second.info.output.hash).not.toBe(first.info.output.hash);
  const again = await requestRoi(page, input.giant.views[0]);
  expect(again.info.detailEpoch).not.toBe(first.info.detailEpoch);
  expect(again.info.output).toEqual(first.info.output);
  // Reuse's report=None is a Host receipt fact; identical bytes alone do not assert it.
  const current = await page.evaluate(() => window.__troveLibrary.inspect().image!);
  expect(current.snapshot.selectionId).toBe(selection);
  expect(current.snapshot.error).toBeNull();
  expect(current.peakLayers).toBeLessThanOrEqual(3);
  expect(current.preview!.visible).toBe(true);
  expect(current.preview!.info.original.hash).toBe(input.giant.hash);
  await page.getByTestId("library-original").click();
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "DerivativeRequired");
  const original = await page.evaluate(() => window.__troveMedia.session()!.snapshot().source);
  expect(original.identity).toEqual({ tag: "Cas", hash: input.giant.hash });
  expect(original.representation.tag).toBe("Original");
  const drained = await page.evaluate(() => window.__troveLibrary.inspect().image!);
  expect(drained.closeReport).toMatchObject({ firstError: null, cleanupErrors: [], operationSettled: true, mediaDrained: true });
  expect(drained).toMatchObject({ disposed: true, pending: 0, draining: 0, layers: [], firstPlatformError: null, cleanupErrors: [] });
  await closeLibrary(page);
});

test("M13 actual oriented sources 5–8 place full PNG outputs at DPR2", async ({ page, input }) => {
  // Four independently provisioned images, each Preview plus two real ROI operations.
  test.setTimeout(12 * 240_000 + 120_000);
  await bootLibrary(page, input);
  for (const image of input.oriented) {
    await openRoiOriginal(page, image, false);
    for (const view of image.views) await requestRoi(page, view);
    await page.getByRole("button", { name: "Close", exact: true }).click();
    await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().image?.disposed)).toBe(true);
    expect(await page.evaluate(() => window.__troveLibrary.inspect().image!.closeReport)).toMatchObject({
      firstError: null, cleanupErrors: [], operationSettled: true, mediaDrained: true,
    });
  }
  await closeLibrary(page);
});

test("M13 stale actual HTTP output never attaches and owned close drains the held body", async ({ page, input, http }) => {
  test.setTimeout(4 * 240_000 + 60_000);
  await bootLibrary(page, input, http.url);
  await openRoiOriginal(page, input.giant, true);
  const staleEpoch = await setRoiView(page, input.giant.views[0]);
  http.arm("hold-body", input.giant.views[0].holdRange);
  await page.getByTestId("library-detail").click();
  await expect.poll(() => http.inspect().held, { timeout: 240_000 }).toBe(true);
  expect(http.rows.at(-1)?.hash).toBe(input.giant.views[0].hash);
  expect(await page.evaluate(() => window.__troveLibrary.inspect().image!.detail?.visible ?? false)).toBe(false);
  const latestEpoch = await setRoiView(page, input.giant.views[1]);
  expect(latestEpoch).not.toBe(staleEpoch);
  await page.getByTestId("library-detail").click();
  http.release();
  await expect.poll(() => page.evaluate(() => {
    const image = window.__troveLibrary.inspect().image!;
    return image.detail?.visible && image.detail.complete ? image.detail.info.detailEpoch : null;
  }), { timeout: 240_000 }).toBe(latestEpoch);
  const visible = await page.evaluate(() => window.__troveLibrary.inspect().image!);
  expect(visible.detail!.info.output.hash).toBe(input.giant.views[1].hash);
  expect(visible.peakLayers).toBeLessThanOrEqual(3);
  // Hold another genuine read, then exercise the public Close independently of it.
  await setRoiView(page, input.giant.views[0]);
  http.arm("hold-body", input.giant.views[0].holdRange);
  await page.getByTestId("library-detail").click();
  await expect.poll(() => http.inspect().held, { timeout: 240_000 }).toBe(true);
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().image?.disposed), { timeout: 240_000 }).toBe(true);
  expect(await page.evaluate(() => window.__troveLibrary.inspect().image!.closeReport)).toMatchObject({ firstError: null, cleanupErrors: [], operationSettled: true, mediaDrained: true });
  await expect.poll(() => http.inspect()).toMatchObject({ held: false, active: 0 });
  expect(await page.locator(".library-image-layer").count()).toBe(0);
  await closeLibrary(page);
});

test("M13 full ItemFile watch invalidation retains the exact first close cause", async ({ page, input }) => {
  test.setTimeout(3 * 240_000 + 60_000);
  await bootLibrary(page, input);
  await openRoiOriginal(page, input.giant, true);
  await requestRoi(page, input.giant.views[0]);
  try {
    // The coordinator changes the giant Item's MIME, keeping its hash and size.
    // This must use the actual product mutation API and a committed receipt.
    await changeRoiSource(input, true);
    await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().image?.disposed), { timeout: 240_000 }).toBe(true);
    const closed = await page.evaluate(async () => {
      const image = window.__troveLibrary.image()!;
      const first = await image.close();
      const second = await image.close();
      return { same: first === second, variant: first?.firstError?.variant, report: first, image: image.inspect() };
    });
    expect(closed.same).toBe(true);
    expect(closed.variant).toBe("VersionChanged");
    expect(closed.report).toMatchObject({ operationSettled: true, mediaDrained: true });
    expect(closed.image).toMatchObject({ pending: 0, draining: 0, layers: [] });
    expect(await page.locator(".library-image-layer").count()).toBe(0);
    await closeLibrary(page, false);
  } finally { await changeRoiSource(input, false); }
});
