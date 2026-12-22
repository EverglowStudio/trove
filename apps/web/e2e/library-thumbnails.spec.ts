import { expect, test as base } from "playwright/test";
import { bootLibrary, closeLibrary } from "./library-support/browser.ts";
import { libraryHttp } from "./library-support/http.ts";
import { changeRoiSource, requestRoi } from "./library-support/roi.ts";
import { assertThumbnailDrain, readyThumbnails, thumbnailFolder, thumbnailInput, verifyThumbnail } from "./library-support/thumbnails.ts";
import type { ThumbnailInput } from "./library-support/thumbnails.ts";

const test = base.extend<{ input: ThumbnailInput; http: Awaited<ReturnType<typeof libraryHttp>> }>({
  input: async ({}, use) => { await use(thumbnailInput()); },
  http: async ({ input }, use) => {
    const boundary = await libraryHttp(input.roi.url);
    try { await use(boundary); } finally { await boundary.close(); }
  },
});
test.describe.configure({ mode: "serial" });
test.use({ trace: "off", screenshot: "off", video: "off", deviceScaleFactor: 2, viewport: { width: 1800, height: 1500 } });
test.afterEach(async ({ page }) => {
  await page.evaluate(async () => {
    if (window.__libraryContractThumbnailGuard) window.__troveMedia.releaseReference(window.__libraryContractThumbnailGuard);
    window.__libraryContractThumbnailGuard = null;
    if (window.__libraryContractThumbnailMedia) window.__troveMedia.releaseReference(window.__libraryContractThumbnailMedia);
    window.__libraryContractThumbnailMedia = null;
    await window.__troveLibrary?.close();
  });
});

test("four visible Library thumbnails keep real pixels through self-publication and scroll", async ({ page, input }) => {
  test.setTimeout(8 * 240_000 + 60_000);
  await bootLibrary(page, input.roi);
  await thumbnailFolder(page, input);
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().thumbnails?.layers.filter(layer => layer.visible).length ?? 0), { timeout: 240_000 }).toBeGreaterThan(0);
  const first = await page.evaluate(() => {
    const library = window.__troveLibrary.library()!;
    const view = library.snapshot().thumbnails;
    const layer = window.__troveLibrary.inspect().thumbnails!.layers.find(layer => layer.visible)!;
    const index = view.rows.findIndex(row => JSON.stringify([row.source.itemId, row.source.entryId]) === layer.key);
    window.__libraryContractThumbnailGuard = library.thumbnail(view.visibleEpoch, index);
    window.__libraryContractThumbnailCanvas = document.querySelector<HTMLCanvasElement>(`[data-library-item="${view.rows[index]!.source.itemId}"] .library-thumbnail-layer canvas`);
    return { id: view.rows[index]!.source.itemId, hash: layer.info.file.hash, submissions: window.__troveLibrary.inspect().thumbnails!.counts.submissions };
  });
  const all = await readyThumbnails(page, 4);
  expect(all.counts.submissions).toBe(first.submissions);
  const retained = await page.evaluate(id => {
    window.__libraryContractThumbnailGuard!.ensureCurrent(window.__troveLibrary.library()!.snapshot().thumbnails.visibleEpoch);
    return document.querySelector(`[data-library-item="${id}"] .library-thumbnail-layer canvas`) === window.__libraryContractThumbnailCanvas;
  }, first.id);
  expect(retained).toBe(true);
  for (const row of all.snapshot.rows) {
    const image = input.images.find(image => image.itemId === row.source.itemId)!;
    await verifyThumbnail(page, image, input.pngs.get(image.itemId)!);
  }
  await page.getByTestId("library-entries").evaluate(list => { list.scrollTop = list.scrollHeight; });
  const scrolled = await readyThumbnails(page, 1);
  expect(scrolled.snapshot.rows.some(row => row.source.itemId === first.id)).toBe(false);
  expect(await page.evaluate(() => window.__libraryContractThumbnailCanvas!.isConnected)).toBe(false);
  const oldGuard = await page.evaluate(async () => {
    try { window.__libraryContractThumbnailGuard!.ensureCurrent(window.__troveLibrary.library()!.snapshot().thumbnails.visibleEpoch); return null; }
    catch (error) { return error instanceof (await window.__troveMedia.ready).LibraryError ? error.variant : "Unexpected"; }
  });
  expect(oldGuard).toBe("Cancelled");
  const fifth = input.images.find(image => image.itemId === scrolled.snapshot.rows[0]!.source.itemId)!;
  await verifyThumbnail(page, fifth, input.pngs.get(fifth.itemId)!);
  await closeLibrary(page);
  await assertThumbnailDrain(page);
});

test("real ROI foreground yields a thumbnail while its renderer and lease pump drain", async ({ page, input }) => {
  // Keep all four thumbnails in the viewport while preview and detail open.
  // Otherwise scrolling releases their leases before the foreground request.
  await page.setViewportSize({ width: 1800, height: 3200 });
  test.setTimeout(8 * 240_000 + 60_000);
  await bootLibrary(page, input.roi);
  await thumbnailFolder(page, input);
  const four = await readyThumbnails(page, 4);
  expect(four.snapshot.rows.some(row => row.source.itemId === input.roi.giant.itemId)).toBe(true);
  await page.getByTestId(`library-item-${input.roi.giant.itemId}`).getByRole("button").click();
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "DerivativeRequired");
  await page.getByTestId("library-preview").click();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().image?.preview?.visible), { timeout: 240_000 }).toBe(true);
  expect(await page.evaluate(() => window.__troveLibrary.inspect().image!.original)).toMatchObject({
    phase: "Closed", budget: { resources: 0, inFlight: 0, compressedBytes: 0n, decodedBytes: 0n },
  });
  await readyThumbnails(page, 4);
  await requestRoi(page, input.roi.giant.views[0]);
  const actual = await page.evaluate(() => window.__troveLibrary.inspect());
  expect(actual.thumbnails!.counts.yielded).toBeGreaterThan(four.counts.yielded);
  expect(actual.thumbnails!.counts.submissions).toBe(four.counts.submissions);
  expect(actual.thumbnails!.snapshot.rows).toHaveLength(4);
  expect(actual.thumbnails!.layers.filter(layer => layer.visible).length).toBeLessThanOrEqual(3);
  expect(actual.thumbnails!.lastClosed.length).toBeGreaterThan(0);
  for (const layer of actual.thumbnails!.lastClosed) expect(layer).toMatchObject({ attached: false,
    media: { phase: "Closed", budget: { resources: 0, inFlight: 0, compressedBytes: 0n, decodedBytes: 0n } } });
  expect(actual.image!.preview!.visible && actual.image!.detail!.visible).toBe(true);
  await closeLibrary(page);
  await assertThumbnailDrain(page);
});

test("held real thumbnail bytes detach and drain on Library close", async ({ page, input, http }) => {
  test.setTimeout(7 * 240_000 + 60_000);
  await bootLibrary(page, input.roi, http.url);
  await thumbnailFolder(page, input);
  await readyThumbnails(page, 4);
  const folderSummary = page.locator("details").filter({ has: page.getByTestId("library-entries") }).locator("summary");
  await folderSummary.click();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().thumbnails)).toMatchObject({ layers: [], draining: 0, windowClosing: false });
  await page.getByTestId("library-entries").evaluate(list => {
    (list as HTMLElement).style.gridTemplateColumns = "240px";
    (list as HTMLElement).style.width = "240px";
    list.scrollTop = 0;
  });
  const id = await page.evaluate(() => window.__troveLibrary.library()!.snapshot().entries[0]!.itemId);
  const first = input.images.find(image => image.itemId === id)!;
  http.arm("hold-body", `bytes=0-${Math.min(Number(first.preview.size), 65_536) - 1}`);
  await folderSummary.click();
  await expect.poll(() => http.inspect().held, { timeout: 240_000 }).toBe(true);
  expect(http.rows.at(-1)?.hash).toBe(first.preview.hash);
  expect(await page.evaluate(() => window.__troveLibrary.inspect().io!.activeBodies)).toBeGreaterThan(0);
  await page.getByRole("button", { name: "Close library", exact: true }).click();
  await closeLibrary(page);
  await assertThumbnailDrain(page);
  await expect.poll(() => http.inspect()).toMatchObject({ held: false, active: 0 });
});

test("thumbnail full-file watch guard retains VersionChanged without automatic retry", async ({ page, input }) => {
  test.setTimeout(7 * 240_000 + 60_000);
  await bootLibrary(page, input.roi);
  await thumbnailFolder(page, input);
  await readyThumbnails(page, 4);
  const before = await page.evaluate(id => {
    const library = window.__troveLibrary.library()!;
    const view = library.snapshot();
    const index = view.thumbnails.rows.findIndex(row => row.source.itemId === id);
    window.__libraryContractThumbnailGuard = library.thumbnail(view.thumbnails.visibleEpoch, index);
    return { file: view.thumbnails.rows[index]!.source.file!, submissions: window.__troveLibrary.inspect().thumbnails!.counts.submissions };
  }, input.roi.giant.itemId);
  try {
    await changeRoiSource(input.roi, true);
    await expect.poll(() => page.evaluate(id => window.__troveLibrary.library()!.snapshot().thumbnails.rows.find(row => row.source.itemId === id)?.error?.variant, input.roi.giant.itemId), { timeout: 240_000 }).toBe("VersionChanged");
    const observed = await page.evaluate(async () => {
      try { window.__libraryContractThumbnailGuard!.ensureCurrent(window.__troveLibrary.library()!.snapshot().thumbnails.visibleEpoch); return null; }
      catch (error) { return error instanceof (await window.__troveMedia.ready).LibraryError ? error.variant : "Unexpected"; }
    });
    expect(observed).toBe("VersionChanged");
    await expect(page.getByTestId(`library-item-${input.roi.giant.itemId}`).locator(".library-thumbnail-layer")).toHaveCount(0);
    await changeRoiSource(input.roi, false);
    await expect.poll(() => page.evaluate(id => {
      const view = window.__troveLibrary.library()!.snapshot();
      return !view.loading && !view.thumbnails.validationPending ? view.entries.find(row => row.itemId === id)?.file : null;
    }, input.roi.giant.itemId)).toEqual(before.file);
    const failed = await page.evaluate(id => {
      const value = window.__troveLibrary.inspect().thumbnails!;
      return { submissions: value.counts.submissions, issue: value.issue,
        variant: value.snapshot.rows.find(row => row.source.itemId === id)?.error?.variant };
    }, input.roi.giant.itemId);
    expect(failed.submissions).toBe(before.submissions);
    expect(failed.variant).toBe("VersionChanged");
    expect(failed.issue).toBe("Library.VersionChanged");
    await page.getByRole("button", { name: "Retry visible thumbnails", exact: true }).click();
    await readyThumbnails(page, 4);
    await verifyThumbnail(page, input.roi.giant, input.pngs.get(input.roi.giant.itemId)!);
    await closeLibrary(page);
    // VersionChanged is the row/guard error; the actual Rust window contract
    // retains a successful close when all owned media/control cleanup succeeds.
    await assertThumbnailDrain(page);
  } finally { await changeRoiSource(input.roi, false); }
});
