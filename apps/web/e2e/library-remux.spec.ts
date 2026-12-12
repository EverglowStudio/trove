import { readFileSync } from "node:fs";
import { entryKey } from "../src/library/selection.ts";
import { expect, test } from "playwright/test";
import { bootLibrary, closeLibrary, libraryOpened, presentFrames } from "./library-support/browser.ts";

interface Input {
  url: string;
  workspaceId: string;
  itemId: string;
  original: { hash: string; size: string };
  streams: { index: number; kind: string; codec: string }[];
  seekUs: string;
  token: string;
}

function input(): Input {
  const path = process.env.TROVE_M13_REMUX_INPUT;
  const token = process.env.TROVE_LIBRARY_TOKEN;
  if (!path || !token) throw new Error("Library derivation remux requires a prepared authenticated Host input and its token.");
  const value = JSON.parse(readFileSync(path, "utf8")) as Omit<Input, "token">;
  if (!value.url || !value.workspaceId || !value.itemId || !value.original
    || !/^[a-f0-9]{64}$/.test(value.original.hash) || !/^\d+$/.test(value.original.size) || BigInt(value.original.size) <= 0n
    || !/^\d+$/.test(value.seekUs) || BigInt(value.seekUs) <= 0n || !Array.isArray(value.streams)
    || value.streams.length === 0 || value.streams.some(stream => !Number.isSafeInteger(stream.index) || stream.index < 0 || !stream.kind || !stream.codec)
    || new Set(value.streams.map(stream => stream.index)).size !== value.streams.length) throw new Error("Invalid Library derivation remux input receipt.");
  return { ...value, token };
}

// Authenticated HTTP traces can contain capabilities; record only actual bounded facts.
test.use({ trace: "off", screenshot: "off", video: "off" });

async function choose(page: Parameters<typeof bootLibrary>[0], value: Input) {
  await bootLibrary(page, value);
  await libraryOpened(page);
  await expect.poll(() => page.evaluate(item => {
    const entry = window.__troveLibrary.inspect().snapshot?.entries.find(entry => entry.itemId === item);
    return entry?.file ? { hash: entry.file.hash, size: entry.file.size.toString() } : null;
  }, value.itemId)).toEqual(value.original);
  await page.getByText("Make an MP4", { exact: true }).click();
  const rows = await page.evaluate(id => window.__troveLibrary.inspect().snapshot!.entries.filter(row => row.itemId === id), value.itemId);
  expect(rows).toHaveLength(1);
  await page.getByLabel("Video file", { exact: true }).selectOption(entryKey(rows[0]!));
  await page.getByRole("button", { name: "Inspect video tracks", exact: true }).click();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().video?.phase)).toBe("Choosing");
  const tracks = await page.evaluate(() => window.__troveLibrary.inspect().video!.tracks.map(({ index, kind, codec }) => ({ index, kind, codec })));
  expect(tracks).toEqual(value.streams.map(({ index, kind, codec }) => ({ index, kind, codec })));
  expect(await page.evaluate(() => window.__troveLibrary.inspect().video!.selected)).toEqual([]);
  return tracks;
}

test("explicit actual tracks create MP4, play and seek with immutable original and owned close", async ({ page }, info) => {
  const value = input();
  const ranges: { status: number; hash: string; range: string; length: string | null; contentRange: string | null }[] = [];
  const pending: Promise<void>[] = [];
  page.on("response", response => {
    const match = /^\/weft\/files\/([a-f0-9]{64})$/.exec(new URL(response.url()).pathname);
    if (!match) return;
    pending.push((async () => {
      ranges.push({ status: response.status(), hash: match[1]!, range: response.request().headers().range ?? "",
        length: await response.headerValue("content-length"), contentRange: await response.headerValue("content-range") });
    })());
  });
  try {
    const tracks = await choose(page, value);
    const videos = tracks.filter(track => track.kind === "Video" && track.codec === "h264");
    const audios = tracks.filter(track => track.kind === "Audio" && track.codec === "aac");
    expect(videos).toHaveLength(1);
    expect(audios).toHaveLength(1);
    for (const track of [...videos, ...audios]) await page.getByLabel(`Track ${track.index} ${track.kind}`, { exact: true }).check();
    await page.getByRole("button", { name: "Create MP4", exact: true }).click();
    // A fresh remote publication precedes renderer startup; the existing 60s test budget remains.
    await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().video?.phase),
      { timeout: 30_000 }).toBe("Closed");
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
    const result = await page.evaluate(() => {
      const inspected = window.__troveLibrary.inspect();
      const media = inspected.video!.output!;
      window.__libraryContractSession = window.__troveMedia.session()!;
      window.__libraryContractVideo = document.querySelector("video")!;
      window.__libraryContractUrl = window.__libraryContractVideo.currentSrc;
      return { original: inspected.snapshot!.entries.find(entry => entry.itemId === media.itemId)!.file,
        file: { hash: media.file.hash, size: media.file.size.toString(), mediaType: media.file.mediaType },
        item: media.itemId, representation: media.representation,
        probeClose: inspected.video, backend: window.__libraryContractSession.snapshot().capabilities?.backend };
    });
    expect(result.item).toBe(value.itemId);
    expect(result.file.hash).not.toBe(value.original.hash);
    expect(result.file.mediaType).toBe("video/mp4");
    expect(result.representation).toEqual({ tag: "Remux", original: { tag: "Cas", hash: value.original.hash } });
    expect(result.original?.hash).toBe(value.original.hash);
    expect(result.original?.size.toString()).toBe(value.original.size);
    expect(result.probeClose).toMatchObject({ phase: "Closed", pending: 0, originalClosed: true, issue: null, cleanupErrors: [], originalState: { phase: "Closed" } });
    expect(result.backend).toBe("mediabunny-mse");
    await presentFrames(page);
    const seek = await page.evaluate(position => {
      const before = window.__libraryContractSession.snapshot().generation;
      window.__libraryContractSession.command({ tag: "Seek", positionUs: BigInt(position) });
      return { before, after: window.__libraryContractSession.snapshot().generation };
    }, value.seekUs);
    expect(seek.after).toBe(seek.before + 1n);
    await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().surface.video?.seekFrames ?? 0)).toBeGreaterThan(0);
    expect(await page.evaluate(() => window.__troveLibrary.inspect().io!.maxRead)).toBeLessThanOrEqual(262_144);
    await closeLibrary(page);
    await Promise.all(pending);
    const outputReads = ranges.filter(row => row.hash === result.file.hash);
    expect(outputReads.length).toBeGreaterThan(0);
    for (const row of outputReads) {
      expect(row.status).toBe(206);
      const parts = /^bytes=(\d+)-(\d+)$/.exec(row.range);
      expect(parts).not.toBeNull();
      const size = BigInt(parts![2]!) - BigInt(parts![1]!) + 1n;
      expect(size > 0n && size <= 262_144n).toBe(true);
      expect(row.length).toBe(size.toString());
      expect(row.contentRange).toBe(`bytes ${parts![1]}-${parts![2]}/${result.file.size}`);
    }
    await info.attach("remux-ranges.json", { body: JSON.stringify(outputReads), contentType: "application/json" });
  } finally {
    await page.evaluate(async () => { await window.__troveLibrary?.close(); });
  }
});

test("closing an inspected source drains its real handles without creating a media renderer", async ({ page }) => {
  const value = input();
  try {
    await choose(page, value);
    expect(await page.evaluate(() => window.__troveMedia.session())).toBeNull();
    await page.getByRole("button", { name: "Close video options", exact: true }).click();
    await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().video)).toMatchObject({
      phase: "Closed", pending: 0, originalClosed: true, issue: null, cleanupErrors: [], output: null,
      originalState: { phase: "Closed", budget: { resources: 0, compressedBytes: 0n, decodedBytes: 0n, inFlight: 0 } },
    });
    await closeLibrary(page);
  } finally {
    await page.evaluate(async () => { await window.__troveLibrary?.close(); });
  }
});
