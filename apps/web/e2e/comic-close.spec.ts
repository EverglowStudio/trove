import { createServer } from "node:http";
import type { Page } from "playwright/test";
import { boot, closed, expect, sample, test as base } from "./fixtures.ts";
import { visibleRgbImage } from "./image-product.ts";

interface RangeRow { range: string; ifMatch: string; status: number; bytes: number; blocked: boolean; disconnected: boolean }
interface ComicServer { rows: RangeRow[]; arm(): void; release(): void }
const path = "/__video-contract__/m11-pages.cbz";

// Reuse the existing contract proxy's real transport, without changing Web video files.
const test = base.extend<{ comicServer: ComicServer }>({
  comicServer: async ({}, use) => {
    const archive = sample("comic-cbz");
    const rows: RangeRow[] = [];
    let armed = false;
    let release = () => {};
    let gate = Promise.resolve();
    const server = createServer((request, response) => {
      const row: RangeRow = { range: request.headers.range ?? "", ifMatch: String(request.headers["if-match"] ?? ""),
        status: 0, bytes: 0, blocked: armed, disconnected: false };
      rows.push(row);
      response.on("close", () => { if (!response.writableEnded) row.disconnected = true; });
      void (async () => {
        const match = /^bytes=(\d+)-(\d+)$/.exec(row.range);
        if (request.url !== path || !match || row.ifMatch !== archive.etag) {
          row.status = 412; response.writeHead(412); response.end(); return;
        }
        const start = Number(match[1]); const end = Number(match[2]);
        if (end < start || end >= archive.bytes || end - start + 1 > 262_144) {
          row.status = 416; response.writeHead(416); response.end(); return;
        }
        const bytes = archive.data.subarray(start, end + 1);
        row.status = 206;
        response.writeHead(206, { ETag: archive.etag, "Cache-Control": "no-store", "Content-Type": "application/zip",
          "Content-Range": `bytes ${start}-${end}/${archive.bytes}`, "Content-Length": String(bytes.length),
          "X-M11-Payload": row.blocked ? "blocked" : "normal" });
        if (row.blocked) {
          response.flushHeaders(); response.write(bytes.subarray(0, 1)); row.bytes = 1;
          await gate;
          if (response.destroyed) return;
          response.end(bytes.subarray(1));
        } else response.end(bytes);
        row.bytes = bytes.length;
      })().catch(() => response.destroy());
    });
    await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(4197, "127.0.0.1", resolve); });
    try { await use({ rows, arm() { armed = true; gate = new Promise<void>(resolve => { release = resolve; }); }, release() { release(); } }); }
    finally { release(); server.closeAllConnections(); await new Promise<void>(resolve => server.close(() => resolve())); }
  },
});

interface ClosedReceipt {
  phase: string; error: string | null; declared: boolean; compressed: string; decoded: string; resources: number; inFlight: number;
  cleanupErrors: (string | null)[]; omittedCleanupErrors: number; returnedMatchesSnapshot: boolean;
}
interface BodyError {
  name: string | null; message: string | null; domException: boolean; signalAborted: boolean; sameReason: boolean; reasonName: string | null;
}
declare global {
  interface Window {
    __comicContractClose: { receipt: ClosedReceipt | null; disposed: boolean };
    __comicContractBody: { bytes: number; pending: number; aborted: boolean; sameAbortReason: boolean };
    __comicContractBodyErrors: { read: BodyError | null; cancel: BodyError | null; cancelStarted: boolean; cancelSettled: boolean; sameReadError: boolean };
    __comicContractFile: { armed: boolean; entered: boolean; release(): void };
    __comicContractWindow: { peak: number; wheels: number; scrolls: number; stop(): void };
  }
}

const stripObservation = { timeout: 20_000, intervals: [50] };

async function observeComicWindow(page: Page) {
  await page.evaluate(() => {
    const viewport = document.querySelector<HTMLElement>('.comic-viewport')!;
    const evidence = window.__comicContractWindow = { peak: 0, wheels: 0, scrolls: 0, stop() {} };
    const sample = () => { evidence.peak = Math.max(evidence.peak, viewport.querySelectorAll('.comic-page').length); };
    const wheel = (event: WheelEvent) => { if (event.isTrusted) evidence.wheels++; };
    const scroll = () => { evidence.scrolls++; };
    const observer = new MutationObserver(sample);
    observer.observe(viewport, { childList: true, subtree: true });
    viewport.addEventListener("wheel", wheel);
    viewport.addEventListener("scroll", scroll);
    evidence.stop = () => {
      sample(); observer.disconnect();
      viewport.removeEventListener("wheel", wheel); viewport.removeEventListener("scroll", scroll);
    };
    sample();
  });
}

async function goRank(page: Page, rank: number) {
  await page.getByLabel("Go to page", { exact: true }).fill(String(rank + 1));
  await page.getByRole("button", { name: "Go", exact: true }).click();
}

async function submittedComicPage(page: Page, rank: number) {
  await expect.poll(() => page.evaluate(rank => {
    const image = window.__troveMedia.inspect().comic?.pages.find(value => value.rank === rank)?.image;
    const canvas = document.querySelector<HTMLCanvasElement>(`.comic-page[data-rank="${rank}"] canvas`);
    return image?.phase === "Submitted" && image.submitted?.generation === image.generation
      && !!canvas?.isConnected && canvas.width > 0 && canvas.height > 0
      && getComputedStyle(canvas).visibility === "visible"
      && canvas.getContext("2d")!.getImageData(Math.floor(canvas.width / 2), Math.floor(canvas.height / 2), 1, 1).data[3]! > 0;
  }, rank), stripObservation).toBe(true);
}

async function stripAnchor(page: Page, rank: number) {
  await expect.poll(() => page.evaluate(rank => {
    const comic = window.__troveMedia.inspect().comic;
    const viewport = document.querySelector<HTMLElement>('.comic-viewport')!;
    const ranks = Array.from(viewport.querySelectorAll<HTMLElement>('.comic-page'), cell => Number(cell.dataset.rank));
    return comic?.reader?.mode === "VerticalStrip" && comic.reader.first === rank
      && ranks.length > 0 && ranks.length <= 3 && ranks.join() === comic.reader.visible.join()
      && comic.pages.map(value => value.rank).join() === ranks.join()
      && Math.abs(viewport.scrollTop - rank * viewport.clientHeight) <= 1;
  }, rank), stripObservation).toBe(true);
  await submittedComicPage(page, rank);
}

async function stripClosed(page: Page) {
  await retire(page, "Close");
  await retired(page, "Close", null);
  expect(await page.evaluate(() => window.__troveMedia.inspect().comic?.reader?.closed)).toBe(true);
  const peak = await page.evaluate(() => { window.__comicContractWindow.stop(); return window.__comicContractWindow.peak; });
  expect(peak).toBeLessThanOrEqual(3);
}

async function finishComic(page: Page) {
  if (await page.evaluate(() => window.__troveMedia.inspect().closeComplete)) return;
  const close = page.getByRole("button", { name: "Close", exact: true });
  if (await close.isEnabled()) await close.click();
  await closed(page);
}

for (const mode of ["Paged", "DoublePage"] as const) {
  base(`strip anchor: nonzero ${mode} to strip retains the current page`, async ({ page }) => {
    await boot(page);
    await page.getByLabel("Choose media files").setInputFiles(sample("comic-cbz").path);
    await firstPage(page); await observeComicWindow(page);
    await goRank(page, 1); await submittedComicPage(page, 1);
    if (mode === "DoublePage") {
      await page.getByLabel("Reading layout").selectOption(mode);
      await page.getByLabel("Reading direction").selectOption("RightToLeft");
      await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.reader?.visible), stripObservation).toEqual([2, 1]);
      await submittedComicPage(page, 1);
    }
    const oldCanvas = await page.locator('.comic-page[data-rank="1"] canvas').elementHandle();
    if (!oldCanvas) throw new Error("Current nonzero page surface missing");
    try {
      await page.getByLabel("Reading layout").selectOption("VerticalStrip");
      await stripAnchor(page, 1);
      await expect.poll(() => oldCanvas.evaluate((node: HTMLCanvasElement) => ({ connected: node.isConnected, width: node.width, height: node.height })), stripObservation)
        .toEqual({ connected: false, width: 0, height: 0 });
      await stripClosed(page);
    } finally { await finishComic(page); await oldCanvas.dispose(); }
  });
}

base("strip anchor: Go positions its target and real wheel still measures the visible window", async ({ page }) => {
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles(sample("comic-cbz").path);
  await firstPage(page); await observeComicWindow(page);
  try {
    await page.getByLabel("Reading layout").selectOption("VerticalStrip");
    await stripAnchor(page, 0);
    await goRank(page, 3); await stripAnchor(page, 3);
    await goRank(page, 1); await stripAnchor(page, 1);
    const viewport = page.getByLabel("Comic pages", { exact: true });
    const before = await viewport.evaluate(node => ({ top: node.scrollTop, height: node.clientHeight, scrolls: window.__comicContractWindow.scrolls }));
    await viewport.hover();
    await page.mouse.wheel(0, -Math.floor(before.height / 2));
    await expect.poll(() => page.evaluate(before => {
      const comic = window.__troveMedia.inspect().comic!;
      const viewport = document.querySelector<HTMLElement>('.comic-viewport')!;
      const bounds = viewport.getBoundingClientRect();
      const cells = Array.from(viewport.querySelectorAll<HTMLElement>('.comic-page'));
      const visible = cells.filter(cell => { const rect = cell.getBoundingClientRect(); return rect.bottom > bounds.top && rect.top < bounds.bottom; });
      return window.__comicContractWindow.wheels > 0 && window.__comicContractWindow.scrolls > before.scrolls
        && viewport.scrollTop > 0 && viewport.scrollTop < before.top
        && comic.reader?.first === 0 && comic.reader.visible.join() === "0,1"
        && cells.map(cell => Number(cell.dataset.rank)).join() === "0,1" && visible.length === 2;
    }, before), stripObservation).toBe(true);
    await submittedComicPage(page, 0); await submittedComicPage(page, 1);
    // Same-first Go must also realign an already rendered fractional strip window.
    await goRank(page, 0); await stripAnchor(page, 0);
    await goRank(page, 3); await stripAnchor(page, 3);
    await page.getByLabel("Reading layout").selectOption("Paged");
    await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.reader), stripObservation)
      .toMatchObject({ mode: "Paged", first: 3, visible: [3] });
    await submittedComicPage(page, 3);
    await stripClosed(page);
  } finally { await finishComic(page); }
});

base("strip anchor: latest layout and Go cannot revive pages after Close during a retained File read", async ({ page }) => {
  await page.addInitScript(() => {
    let release = () => {};
    const gate = new Promise<void>(resolve => { release = resolve; });
    const observation: Window["__comicContractFile"] = window.__comicContractFile = { armed: false, entered: false, release };
    const slice = File.prototype.slice;
    File.prototype.slice = function (this: File, start?: number, end?: number, type?: string) {
      const blob = slice.call(this, start, end, type);
      const read = blob.arrayBuffer.bind(blob);
      blob.arrayBuffer = async () => {
        const bytes = await read(); // Keep the real File bytes and their original result.
        if (observation.armed && !observation.entered) {
          observation.entered = true;
          await gate; // Hold one completion, never pretend cancellation completed it.
        }
        return bytes;
      };
      return blob;
    };
  });
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles(sample("comic-cbz").path);
  await firstPage(page); await observeComicWindow(page);
  const oldCanvas = await page.locator('.comic-page[data-rank="0"] canvas').elementHandle();
  if (!oldCanvas) throw new Error("Initial page surface missing");
  try {
    await page.evaluate(() => { window.__comicContractFile.armed = true; });
    await goRank(page, 1);
    await expect.poll(() => page.evaluate(() => window.__comicContractFile.entered), stripObservation).toBe(true);
    await page.getByLabel("Reading layout").selectOption("DoublePage");
    await goRank(page, 3);
    await page.getByLabel("Reading layout").selectOption("VerticalStrip");
    await retire(page, "Close");
    await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().phase), stripObservation).toBe("Closing");
    const retained = await page.evaluate(() => ({ state: window.__troveMedia.session()!.snapshot(),
      source: window.__troveMedia.inspect().source, close: window.__comicContractClose }));
    expect(retained.state.closeResult).toBeNull();
    expect(retained.state.budget.compressedBytes).toBeGreaterThan(0n);
    expect(retained.state.budget.resources).toBeGreaterThan(0);
    expect(retained.source?.activeReads).toBe(1);
    expect(retained.close).toEqual({ receipt: null, disposed: false });
    expect(await oldCanvas.evaluate((node: HTMLCanvasElement) => ({ connected: node.isConnected, width: node.width, height: node.height })))
      .toEqual({ connected: false, width: 0, height: 0 });
    await page.evaluate(() => window.__comicContractFile.release());
    await retired(page, "Close", null);
    expect(await page.evaluate(() => window.__troveMedia.inspect().comic?.reader))
      .toMatchObject({ closed: true, first: 3, mode: "VerticalStrip" });
    const peak = await page.evaluate(() => { window.__comicContractWindow.stop(); return window.__comicContractWindow.peak; });
    expect(peak).toBeLessThanOrEqual(3);
  } finally {
    await page.evaluate(() => window.__comicContractFile.release());
    await finishComic(page);
    await oldCanvas.dispose();
  }
});

async function observeRootClose(page: Page) {
  await page.evaluate(async () => {
    const api = await window.__troveMedia.ready;
    const session = window.__troveMedia.session()!;
    const evidence: Window["__comicContractClose"] = window.__comicContractClose = {
      receipt: null,
      get disposed() {
        try { session.snapshot(); return false; }
        catch (error) {
          if (!(error instanceof window.__troveMedia.UniffiError)) throw error;
          return error.errorName === "UniffiUseAfterDispose";
        }
      },
    };
    const close = session.close.bind(session);
    session.close = async options => {
      let failure: unknown = null;
      let result: Awaited<ReturnType<typeof close>> | null = null;
      try { result = await close(options); return result; } catch (error) { failure = error; throw error; }
      finally {
        const state = session.snapshot();
        const report = state.closeResult;
        evidence.receipt = { phase: state.phase, error: report?.firstError?.variant ?? null,
          cleanupErrors: report?.cleanupErrors.map(error => error.variant ?? null) ?? [],
          omittedCleanupErrors: report?.omittedCleanupErrors ?? 0,
          returnedMatchesSnapshot: result !== null && report !== null
            && result.firstError?.variant === report.firstError?.variant
            && JSON.stringify(result.cleanupErrors.map(error => error.variant)) === JSON.stringify(report.cleanupErrors.map(error => error.variant))
            && result.omittedCleanupErrors === report.omittedCleanupErrors,
          declared: (failure === null || failure instanceof api.MediaError) && report !== null
            && (report.firstError === null || report.firstError instanceof api.MediaError)
            && report.cleanupErrors.every(error => error instanceof api.MediaError),
          compressed: String(state.budget.compressedBytes), decoded: String(state.budget.decodedBytes),
          resources: state.budget.resources, inFlight: state.budget.inFlight };
      }
    };
  });
}

async function observeBody(page: Page) {
  await page.addInitScript(() => {
    const evidence: Window["__comicContractBody"] = window.__comicContractBody = { bytes: 0, pending: 0, aborted: false, sameAbortReason: false };
    const errors: Window["__comicContractBodyErrors"] = window.__comicContractBodyErrors = {
      read: null, cancel: null, cancelStarted: false, cancelSettled: false, sameReadError: false,
    };
    const fetch = window.fetch.bind(window);
    window.fetch = async (input, init) => {
      const response = await fetch(input, init);
      if (response.headers.get("X-M11-Payload") !== "blocked" || !response.body) return response;
      init?.signal?.addEventListener("abort", () => { evidence.aborted = true; }, { once: true });
      const describe = (error: unknown): BodyError => ({
        name: error instanceof Error ? error.name : null, message: error instanceof Error ? error.message : null,
        domException: error instanceof DOMException, signalAborted: init?.signal?.aborted === true,
        sameReason: init?.signal?.aborted === true && error === init.signal.reason,
        reasonName: init?.signal?.reason instanceof Error ? init.signal.reason.name : null,
      });
      const getReader = response.body.getReader.bind(response.body);
      Object.defineProperty(response.body, "getReader", { value: () => {
        const reader = getReader();
        const read = reader.read.bind(reader);
        let readError: unknown;
        reader.read = async () => {
          evidence.pending++;
          try { const part = await read(); if (!part.done) evidence.bytes += part.value.byteLength; return part; }
          catch (error) {
            readError = error; errors.read = describe(error);
            evidence.sameAbortReason = init?.signal?.aborted === true && error === init.signal.reason; throw error;
          }
          finally { evidence.pending--; }
        };
        const cancel = reader.cancel.bind(reader);
        reader.cancel = async reason => {
          errors.cancelStarted = true;
          try { await cancel(reason); }
          catch (error) { errors.cancel = describe(error); errors.sameReadError = errors.read !== null && error === readError; throw error; }
          finally { errors.cancelSettled = true; }
        };
        return reader;
      } });
      return response;
    };
  });
}

async function firstPage(page: Page) {
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.index?.pages.map(value => value.name))).toEqual(
    ["page-1.png", "page-2.jpg", "page-3-broken.png", "page-10.png"]);
  await rgbPage(page);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().source?.activeReads)).toBe(0);
  await observeRootClose(page);
}

async function rgbPage(page: Page) {
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.pages.find(value => value.rank === 0)?.image?.phase)).toBe("Submitted");
  const canvas = page.locator('.comic-page[data-rank="0"] canvas');
  await expect(canvas).toBeVisible();
  const pixels = await canvas.evaluate((node: HTMLCanvasElement) => [[.25, .25], [.75, .25], [.25, .75], [.75, .75]].map(([x, y]) =>
    Array.from(node.getContext("2d")!.getImageData(Math.floor(node.width * x!), Math.floor(node.height * y!), 1, 1).data)));
  const colors = [[220, 32, 32, 255], [32, 200, 32, 255], [32, 64, 220, 255], [230, 210, 32, 255]];
  for (const [index, pixel] of pixels.entries()) for (const [channel, value] of pixel.entries()) {
    expect(Math.abs(value - colors[index]![channel]!)).toBeLessThanOrEqual(3);
  }
}

async function retire(page: Page, action: "Close" | "replace") {
  if (action === "Close") await page.getByRole("button", { name: "Close", exact: true }).click();
  else await page.getByLabel("Choose media files").setInputFiles(sample("image-rgb").path);
}

async function retired(page: Page, action: "Close" | "replace", error: string | null) {
  if (action === "Close") await closed(page);
  else {
    await visibleRgbImage(page);
    if (error) await expect(page.getByRole("alert")).toContainText("The previous media closed with an error.");
  }
  await expect.poll(() => page.evaluate(() => window.__comicContractClose)).toEqual({ disposed: true, receipt: {
    phase: "Closed", error, declared: true, compressed: "0", decoded: "0", resources: 0, inFlight: 0,
    cleanupErrors: [], omittedCleanupErrors: 0, returnedMatchesSnapshot: true,
  } });
  await expect(page.locator(".comic-page canvas")).toHaveCount(0);
  if (action === "replace") { await page.getByRole("button", { name: "Close", exact: true }).click(); await closed(page); }
}

for (const action of ["Close", "replace"] as const) {
  test(`${action}: indexed CBZ cancels a blocked real page payload`, async ({ page, comicServer }, info) => {
    await observeBody(page); await boot(page);
    const archive = sample("comic-cbz");
    await page.getByRole("button", { name: "Open channel", exact: true }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByLabel("Media name").fill("pages.cbz");
    await dialog.getByLabel("Server path").fill(path);
    await dialog.getByLabel("Version (strong ETag)").fill(archive.etag);
    await dialog.getByLabel("Size in bytes").fill(String(archive.bytes));
    await dialog.getByRole("button", { name: "Open preview" }).click();
    await firstPage(page);
    comicServer.arm(); // Index and first page have already completed on real bytes.
    await page.getByLabel("Reading layout").selectOption("DoublePage");
    await expect.poll(() => page.evaluate(() => window.__comicContractBody)).toMatchObject({ bytes: 1, pending: 1, aborted: false });
    await rgbPage(page); // A returned page's pixels coexist with the blocked read.
    const oldCanvas = await page.locator('.comic-page[data-rank="0"] canvas').elementHandle();
    if (!oldCanvas) throw new Error("Actual first page surface missing");
    try {
      expect(await page.evaluate(() => window.__troveMedia.inspect().comic?.pages[1]?.image)).toBeNull();
      await retire(page, action);
      await retired(page, action, null);
      await expect.poll(() => page.evaluate(() => window.__comicContractBody)).toMatchObject({ bytes: 1, pending: 0, aborted: true });
      // The native body error need not be signal.reason. Keep that identity in
      // diagnostics and require the real body abort and completed reader drain.
      await expect.poll(() => page.evaluate(() => window.__comicContractBodyErrors)).toMatchObject({
        read: { name: "AbortError", domException: true, signalAborted: true },
        cancel: { name: "AbortError", domException: true, signalAborted: true },
        cancelStarted: true, cancelSettled: true,
      });
      await expect.poll(() => comicServer.rows.some(row => row.blocked && row.disconnected)).toBe(true);
      expect(comicServer.rows.every(row => row.status === 206 && row.ifMatch === archive.etag)).toBe(true);
      expect(await oldCanvas.evaluate((node: HTMLCanvasElement) => ({ connected: node.isConnected, width: node.width, height: node.height })))
        .toEqual({ connected: false, width: 0, height: 0 });
    } finally {
      await oldCanvas.dispose();
      await info.attach("comic-payload-ranges.json", { body: JSON.stringify(comicServer.rows), contentType: "application/json" });
      await info.attach("comic-payload-close.json", { body: JSON.stringify(await page.evaluate(() => ({
        body: window.__comicContractBody, errors: window.__comicContractBodyErrors, close: window.__comicContractClose,
      }))), contentType: "application/json" });
      comicServer.release(); // Never releases the blocked body to make Close pass.
    }
  });

  base(`${action}: cancelled page File drain retains its budget and real typed failure`, async ({ page }) => {
    await boot(page);
    await page.evaluate(async bytes => {
      let release = () => {};
      const gate = new Promise<void>(resolve => { release = resolve; });
      const observation: Window["__comicContractFile"] = window.__comicContractFile = { armed: false, entered: false, release };
      class PageBlob extends Blob {
        override async arrayBuffer(): Promise<ArrayBuffer> {
          if (observation.armed) {
            observation.entered = true;
            await gate; // Like a native File read, this boundary cannot be aborted.
            throw new DOMException("Injected page payload File read failure", "NotReadableError");
          }
          return super.arrayBuffer();
        }
      }
      class PageFile extends File {
        override slice(start?: number, end?: number, contentType?: string): Blob {
          return new PageBlob([super.slice(start, end, contentType)]);
        }
      }
      await window.__troveMedia.open({ file: new PageFile([new Uint8Array(bytes)], "pages.cbz") }, "m11-gated-comic",
        document.querySelector<HTMLElement>(".native-surface")!);
    }, Array.from(sample("comic-cbz").data));
    try {
      await firstPage(page);
      await page.evaluate(() => { window.__comicContractFile.armed = true; });
      await page.getByLabel("Reading layout").selectOption("DoublePage");
      await expect.poll(() => page.evaluate(() => window.__comicContractFile.entered)).toBe(true);
      await rgbPage(page);
      const oldCanvas = await page.locator('.comic-page[data-rank="0"] canvas').elementHandle();
      if (!oldCanvas) throw new Error("Actual first page surface missing");
      try {
        await retire(page, action);
        // The old bug remains Opening here: cancellation was behind rendering.
        await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().phase)).toBe("Closing");
        const retained = await page.evaluate(() => ({ state: window.__troveMedia.session()!.snapshot(),
          source: window.__troveMedia.inspect().source, receipt: window.__comicContractClose }));
        expect(retained.state.closeResult).toBeNull();
        expect(retained.state.budget.resources).toBeGreaterThan(0);
        expect(retained.state.budget.compressedBytes).toBeGreaterThan(0n);
        expect(retained.source?.activeReads).toBe(1);
        expect(retained.receipt).toEqual({ receipt: null, disposed: false });
        // Returned image owners can finish their own pixel drain while the
        // unabortable page read still keeps the parent close and I/O lease alive.
        await expect.poll(() => oldCanvas.evaluate((node: HTMLCanvasElement) => ({ connected: node.isConnected, width: node.width, height: node.height })))
          .toEqual({ connected: false, width: 0, height: 0 });
        expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().budget.resources)).toBeGreaterThan(0);
        await page.evaluate(() => window.__comicContractFile.release());
        await retired(page, action, "Io");
        expect(await oldCanvas.evaluate((node: HTMLCanvasElement) => ({ connected: node.isConnected, width: node.width, height: node.height })))
          .toEqual({ connected: false, width: 0, height: 0 });
      } finally { await oldCanvas.dispose(); }
    } finally { await page.evaluate(() => window.__comicContractFile.release()); await page.evaluate(() => window.__troveMedia.close()); }
  });
}
