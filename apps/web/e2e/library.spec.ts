import { expect, test as base } from "playwright/test";
import { libraryInput, replaceVersion } from "./library-support/input.ts";
import type { LibraryInput } from "./library-support/input.ts";
import { libraryHttp } from "./library-support/http.ts";
import type { Fault } from "./library-support/http.ts";
import { bootLibrary, closeLibrary, libraryOpened, openVideo, presentFrames, readTail, sameMedia, tailRange } from "./library-support/browser.ts";

const test = base.extend<{ input: LibraryInput; http: Awaited<ReturnType<typeof libraryHttp>> }>({
  input: async ({}, use) => { await use(libraryInput()); },
  http: async ({ input }, use) => {
    const server = await libraryHttp(input.url);
    try { await use(server); } finally { await server.close(); }
  },
});
// Trace/network archives would retain bearer/capability values. Evidence below
// deliberately contains only hashes, ranges, counts and generated close facts.
test.use({ trace: "off", screenshot: "off", video: "off" });

test("production authentication rejects an invalid token", async ({ page, input }) => {
  // Keep the valid token syntax so rejection comes from server authentication.
  const deniedToken = `${input.token[0] === "a" ? "b" : "a"}${input.token.slice(1)}`;
  await bootLibrary(page, input, input.url, deniedToken);
  await expect(page.getByRole("region", { name: "Server library" }).getByRole("alert")).toContainText("denied");
  expect(await page.evaluate(() => window.__troveLibrary.library())).toBeNull();
  expect(await page.evaluate(() => window.__troveLibrary.inspect().snapshot)).toBeNull();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().io)).toMatchObject({
    closed: true, reads: 0, activeReads: 0, activeBodies: 0, cancellationObservers: 0, pendingCancels: 0,
  });
});

test("real Rust directory replaces its 64-row page and opens a child folder", async ({ page, input }) => {
  await bootLibrary(page, input);
  await libraryOpened(page);
  const first = await page.evaluate(() => window.__troveLibrary.library()!.snapshot());
  expect(first.entries).toHaveLength(64);
  expect(first.hasMore).toBe(true);
  expect(first.parentItemId).toBeNull();
  await expect(page.getByTestId("library-entries").locator("li")).toHaveCount(64);
  await page.getByRole("button", { name: "Next library page", exact: true }).click();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.library()!.snapshot().through)).not.toBe(first.through);
  await libraryOpened(page);
  const second = await page.evaluate(() => window.__troveLibrary.library()!.snapshot());
  expect(second.entries.length).toBeGreaterThan(0);
  expect(second.entries.length).toBeLessThanOrEqual(64);
  expect(second.entries.some(entry => first.entries.some(previous => previous.itemId === entry.itemId))).toBe(false);
  await expect(page.getByTestId("library-entries").locator("li")).toHaveCount(second.entries.length);
  await page.getByRole("button", { name: "Library root", exact: true }).click();
  await page.getByTestId(`library-item-${input.folderItemId}`).getByRole("button").click();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.library()!.snapshot().parentItemId)).toBe(input.folderItemId);
  await libraryOpened(page);
  await closeLibrary(page);
});

test("media larger than 8 MiB uses real bounded Range and presents MSE frames", async ({ page, input }, info) => {
  const ranges: { status: number; range: string; etag: string | null; contentRange: string | null; length: string | null }[] = [];
  const observations: Promise<void>[] = [];
  page.on("response", response => {
    if (!/^\/weft\/files\/[a-f0-9]{64}$/.test(new URL(response.url()).pathname)) return;
    observations.push((async () => {
      ranges.push({ status: response.status(), range: response.request().headers().range ?? "",
        etag: await response.headerValue("etag"), contentRange: await response.headerValue("content-range"), length: await response.headerValue("content-length") });
    })());
  });
  await bootLibrary(page, input);
  await openVideo(page, input);
  await presentFrames(page);
  const seek = await page.evaluate(position => {
    const session = window.__libraryContractSession;
    const previousGeneration = session.snapshot().generation;
    session.command({ tag: "Seek", positionUs: BigInt(position) });
    // Seek resets Rust's Presented counter; only compare within its generation.
    const state = session.snapshot();
    return { previousGeneration, generation: state.generation, reports: Number(state.presentedReports) };
  }, input.media.seekUs);
  expect(seek.generation).toBe(seek.previousGeneration + 1n);
  await expect.poll(() => page.evaluate(generation => {
    const state = window.__libraryContractSession.snapshot();
    return state.generation === generation ? Number(state.presentedReports) : -1;
  }, seek.generation)).toBeGreaterThan(seek.reports);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().surface.video?.seekFrames ?? 0)).toBeGreaterThan(0);
  await sameMedia(page);
  expect(await page.evaluate(() => window.__troveLibrary.inspect().io!.maxRead)).toBeLessThanOrEqual(262_144);
  await closeLibrary(page);
  await Promise.all(observations);
  expect(ranges.length).toBeGreaterThan(0);
  for (const row of ranges) {
    expect(row.status).toBe(206);
    expect(row.etag).toBe(`"${input.media.hash}"`);
    const range = /^bytes=(\d+)-(\d+)$/.exec(row.range);
    expect(range).not.toBeNull();
    const bytes = BigInt(range![2]!) - BigInt(range![1]!) + 1n;
    expect(bytes > 0n && bytes <= 262_144n).toBe(true);
    expect(row.length).toBe(bytes.toString());
    expect(row.contentRange).toBe(`bytes ${range![1]}-${range![2]}/${input.media.size}`);
  }
  await info.attach("production-library-ranges.json", { body: JSON.stringify(ranges), contentType: "application/json" });
});

test("an HTTP 403 renews once for the fixed hash and preserves the MSE session", async ({ page, input, http }, info) => {
  await bootLibrary(page, input, http.url);
  await openVideo(page, input);
  const start = http.rows.length;
  const tickets = http.inspect().openReads;
  http.arm("expiry", tailRange(input).range);
  expect(await readTail(page, input)).toEqual({ bytes: 32_768, error: null });
  const rows = http.rows.slice(start).filter(row => row.range === tailRange(input).range);
  expect(rows.map(row => row.status)).toEqual([403, 206]);
  expect(rows.every(row => row.hash === input.media.hash && row.ifMatch === `"${input.media.hash}"`)).toBe(true);
  expect(rows[1]!.ticket).not.toBe(rows[0]!.ticket);
  expect(http.inspect().openReads - tickets).toBe(1);
  expect(await page.evaluate(() => window.__libraryContractSession.snapshot().sourceRenewals)).toBe(0n);
  await presentFrames(page);
  await sameMedia(page);
  await closeLibrary(page);
  await info.attach("controlled-403-renewal.json", { body: JSON.stringify(rows), contentType: "application/json" });
});

test("a real pause beyond 300 seconds receives server expiry and resumes frames", async ({ page, input, http }, info) => {
  test.setTimeout(390_000);
  await bootLibrary(page, input, http.url);
  await openVideo(page, input);
  const start = http.rows.length;
  const tickets = http.inspect().openReads;
  const paused = Date.now();
  while (Date.now() - paused < 301_000) await page.waitForTimeout(1_000);
  expect(await page.evaluate(() => window.__libraryContractVideo.paused)).toBe(true);
  expect(await readTail(page, input)).toEqual({ bytes: 32_768, error: null });
  const rows = http.rows.slice(start).filter(row => row.range === tailRange(input).range);
  expect(rows.map(row => row.status)).toEqual([403, 206]);
  expect(http.inspect().openReads - tickets).toBe(1);
  expect(rows.every(row => row.hash === input.media.hash)).toBe(true);
  await presentFrames(page);
  await sameMedia(page);
  await closeLibrary(page);
  await info.attach("real-server-expiry.json", { body: JSON.stringify({ pausedMs: Date.now() - paused, rows }), contentType: "application/json" });
});

test("a stale page selection reports VersionChanged after real Item replacement", async ({ page, input }) => {
  await bootLibrary(page, input);
  await libraryOpened(page);
  await page.evaluate(parent => window.__troveLibrary.library()!.showDirectory(parent), input.media.parentItemId);
  const original = await page.evaluate(id => window.__troveLibrary.library()!.snapshot().entries.find(entry => entry.itemId === id)!, input.media.itemId);
  expect(original.file!.hash).toBe(input.media.hash);
  try {
    await replaceVersion(input, true);
    // The real watch refresh must finish before openItem can admit a selection.
    // Retain the original tuple to exercise VersionChanged after that refresh.
    await expect.poll(() => page.evaluate(id => {
      const state = window.__troveLibrary.library()!.snapshot();
      return !state.loading && !state.closing && !state.closed && state.error === null
        ? state.entries.find(entry => entry.itemId === id)?.file?.hash : null;
    }, input.media.itemId)).toBe(input.replacementHash);
    const error = await page.evaluate(async entry => {
      const api = (await window.__troveMedia.ready).trove_ffi;
      try {
        const media = await window.__troveLibrary.library()!.openItem(entry.itemId, entry.file!.hash, entry.file!.size);
        try { await media.close(); } finally { media.dispose(); }
        return null;
      } catch (error) { return error instanceof api.LibraryError ? error.variant : "Unexpected"; }
    }, original);
    expect(error).toBe("VersionChanged");
    await expect.poll(() => page.evaluate(id => window.__troveLibrary.library()!.snapshot().entries.find(entry => entry.itemId === id)?.file?.hash, input.media.itemId)).toBe(input.replacementHash);
    expect(await page.evaluate(() => window.__troveMedia.session())).toBeNull();
    await closeLibrary(page);
  } finally { await replaceVersion(input, false); }
});

test("an opened version stays fixed through Item replacement and ticket renewal", async ({ page, input, http }) => {
  await bootLibrary(page, input, http.url);
  await openVideo(page, input);
  try {
    await replaceVersion(input, true);
    const start = http.rows.length;
    http.arm("expiry", tailRange(input).range);
    expect(await readTail(page, input)).toEqual({ bytes: 32_768, error: null });
    expect(http.rows.slice(start).filter(row => row.range === tailRange(input).range).map(row => row.hash)).toEqual([input.media.hash, input.media.hash]);
    expect(await page.evaluate(() => window.__libraryContractSession.snapshot().source.identity)).toEqual({ tag: "Cas", hash: input.media.hash });
    await presentFrames(page);
    await sameMedia(page);
    await expect.poll(() => page.evaluate(id => window.__troveLibrary.library()!.snapshot().entries.find(entry => entry.itemId === id)?.file?.hash, input.media.itemId)).toBe(input.replacementHash);
    const nextHash = await page.evaluate(async id => {
      const library = window.__troveLibrary.library()!;
      const entry = library.snapshot().entries.find(entry => entry.itemId === id)!;
      const media = await library.openItem(id, entry.file!.hash, entry.file!.size);
      try { return media.info().file.hash; }
      finally { try { await media.close(); } finally { media.dispose(); } }
    }, input.media.itemId);
    expect(nextHash).toBe(input.replacementHash);
    await closeLibrary(page);
  } finally { await replaceVersion(input, false); }
});

for (const [fault, expected] of [
  ["precondition", "SourceChanged"], ["whole", "Integrity"], ["etag", "Integrity"], ["range", "Integrity"],
  ["overflow", "Integrity"], ["disconnect", "Io"], ["denied", "Io"],
] satisfies [Fault, string][]) {
  test(`production source classifies controlled HTTP ${fault} and drains`, async ({ page, input, http }) => {
    await bootLibrary(page, input, http.url);
    await openVideo(page, input);
    const start = http.rows.length;
    http.arm(fault, tailRange(input).range);
    const headers = fault === "disconnect" ? page.waitForResponse(response =>
      new URL(response.url()).origin === http.url && response.request().headers().range === tailRange(input).range) : null;
    const read = readTail(page, input);
    if (headers) {
      try {
        expect((await headers).status()).toBe(206);
        await expect.poll(() => http.inspect().held).toBe(true);
        await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().io?.activeBodies)).toBeGreaterThan(0);
      } finally { http.release(); }
    }
    expect(await read).toEqual({ bytes: 0, error: expected });
    if (fault === "disconnect") await expect.poll(() => http.rows.slice(start)
      .filter(row => row.range === tailRange(input).range)
      .map(row => ({ status: row.status, bytes: row.bytes, disconnected: row.disconnected })))
      .toEqual([{ status: 206, bytes: 1, disconnected: true }]);
    if (fault === "denied") expect(http.rows.slice(start).filter(row => row.status === 403)).toHaveLength(2);
    await closeLibrary(page, false);
    await expect.poll(() => http.inspect().active).toBe(0);
  });
}

test("dropping read and close observers still drains the real held response body", async ({ page, input, http }) => {
  await bootLibrary(page, input, http.url);
  await openVideo(page, input);
  http.arm("hold-body", tailRange(input).range);
  await page.evaluate(async ({ offset, length }) => {
    const api = (await window.__troveMedia.ready).trove_ffi;
    window.__libraryContractReadObserver = new AbortController();
    window.__libraryContractRead = window.__libraryContractSession.readAt(window.__libraryContractSession.snapshot().generation, BigInt(offset), length, "Visible");
    window.__libraryContractReadDone = window.__libraryContractRead.wait({ signal: window.__libraryContractReadObserver.signal }).then(buffer => { buffer.dispose(); return false; },
      error => error instanceof api.UniffiError && error.errorName === "UniffiCancelled");
  }, tailRange(input));
  await expect.poll(() => http.inspect().held).toBe(true);
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().io?.activeBodies)).toBeGreaterThan(0);
  const observers = await page.evaluate(async () => {
    const api = (await window.__troveMedia.ready).trove_ffi;
    const library = window.__troveLibrary.library()!;
    window.__libraryContractReadObserver.abort();
    window.__libraryContractRead.dispose();
    library.beginClose();
    const abort = new AbortController();
    const detached = library.close({ signal: abort.signal }).then(() => false,
      error => error instanceof api.UniffiError && error.errorName === "UniffiCancelled");
    const first = library.close();
    const second = library.close();
    abort.abort();
    const finished = window.__troveLibrary.close();
    const reports = await Promise.all([first, second]);
    await finished;
    return { readDropped: await window.__libraryContractReadDone, closeDropped: await detached,
      reports: reports.map(report => ({ error: report.firstError?.variant ?? null, drained: report.mediaDrained, client: report.clientLocalDrained })) };
  });
  expect(observers.readDropped).toBe(true);
  expect(observers.closeDropped).toBe(true);
  expect(observers.reports[0]).toEqual(observers.reports[1]);
  expect(observers.reports[0]).toEqual({ error: null, drained: true, client: true });
  await closeLibrary(page);
  await expect.poll(() => http.inspect()).toMatchObject({ active: 0, held: false });
  expect(http.rows.some(row => row.range === tailRange(input).range && row.disconnected)).toBe(true);
});
