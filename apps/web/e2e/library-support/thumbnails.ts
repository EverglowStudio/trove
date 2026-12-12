import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { expect } from "playwright/test";
import type { Page } from "playwright/test";
import type { TroveLibraryThumbnail, TroveMediaSession } from "@trove/media-ui/bindings";
import type { RoiImage, RoiInput } from "./roi.ts";
import { roiInput } from "./roi.ts";
import { libraryOpened } from "./browser.ts";
import type {} from "../../src/library/evidence.ts";

export interface ThumbnailInput { roi: RoiInput; images: RoiImage[]; pngs: Map<string, Buffer> }
declare global {
  interface Window {
    __libraryContractThumbnailMedia: TroveMediaSession | null;
    __libraryContractThumbnailGuard: TroveLibraryThumbnail | null;
    __libraryContractThumbnailCanvas: HTMLCanvasElement | null;
  }
}

/** Consume the five real images and independently saved PNGs from the ROI fixture. */
export function thumbnailInput(): ThumbnailInput {
  const roi = roiInput();
  const images = [roi.giant, ...roi.oriented];
  if (new Set(images.map(image => image.itemId)).size !== 5
    || images.some(image => image.parentItemId !== roi.giant.parentItemId)) throw new Error("Thumbnail contracts require five actual images in one prepared folder.");
  const root = join(dirname(process.env.TROVE_LIBRARY_ROI_INPUT!), "png");
  const pngs = new Map<string, Buffer>();
  for (const image of images) {
    const name = image === roi.giant ? "giant" : `exif-${image.metadata.exifOrientation}`;
    const bytes = readFileSync(join(root, `${name}-preview.png`));
    if (BigInt(bytes.length) !== BigInt(image.preview.size)
      || createHash("sha256").update(bytes).digest("hex") !== image.preview.sha256
      || bytes.subarray(0, 8).toString("hex") !== "89504e470d0a1a0a"
      || bytes.readUInt32BE(16) !== image.preview.pixels.width || bytes.readUInt32BE(20) !== image.preview.pixels.height)
      throw new Error("The independent fixture PNG does not match its measured Preview oracle.");
    pngs.set(image.itemId, bytes);
  }
  return { roi, images, pngs };
}

export async function thumbnailFolder(page: Page, input: ThumbnailInput): Promise<void> {
  await libraryOpened(page);
  await page.getByTestId(`library-item-${input.roi.giant.parentItemId}`).getByRole("button").click();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().snapshot?.parentItemId)).toBe(input.roi.giant.parentItemId);
  await libraryOpened(page);
  const ids = await page.evaluate(() => window.__troveLibrary.inspect().snapshot!.entries.map(entry => entry.itemId));
  expect(ids.sort()).toEqual(input.images.map(image => image.itemId).sort());
  await thumbnailLayout(page, 4);
}

export async function thumbnailLayout(page: Page, columns: number): Promise<void> {
  await page.getByTestId("library-entries").evaluate((element, count) => {
    const list = element as HTMLElement;
    // Change real layout, then assert it. No fake IntersectionObserver/viewport.
    list.style.gridTemplateColumns = `repeat(${count}, 240px)`;
    list.style.width = `${count * 240 + (count - 1) * 8}px`;
    const row = list.querySelector<HTMLElement>("li")!;
    list.style.height = `${row.getBoundingClientRect().height}px`;
    list.style.maxHeight = "none";
    list.scrollTop = 0;
  }, columns);
  const actual = await page.getByTestId("library-entries").evaluate(list => {
    const rect = list.getBoundingClientRect();
    const row = list.querySelector("li")!.getBoundingClientRect();
    return { height: rect.height, row: row.height, width: rect.width, dpr: devicePixelRatio };
  });
  expect(actual.dpr).toBe(2);
  expect(actual.height).toBe(actual.row);
  expect(actual.width).toBe(columns * 240 + (columns - 1) * 8);
}

export async function readyThumbnails(page: Page, count: number) {
  await expect.poll(() => page.evaluate(() => {
    const value = window.__troveLibrary.inspect().thumbnails;
    return value && !value.snapshot.validationPending && !value.snapshot.closing
      ? value.layers.filter(layer => layer.visible && !layer.retiring).length : 0;
  }), { timeout: count * 240_000 }).toBe(count);
  const state = await page.evaluate(() => window.__troveLibrary.inspect().thumbnails!);
  expect(state.snapshot.rows.length).toBeLessThanOrEqual(4);
  expect(state.firstPlatformError).toBeNull();
  expect(state.cleanupErrors).toEqual([]);
  expect(state.omittedCleanupErrors).toBe(0);
  expect(state.layers.length).toBeLessThanOrEqual(5);
  return state;
}

export async function verifyThumbnail(page: Page, image: RoiImage, oracle: Buffer): Promise<void> {
  const actual = await page.evaluate(id => {
    const library = window.__troveLibrary.library()!;
    const windowView = library.snapshot().thumbnails;
    const index = windowView.rows.findIndex(row => row.source.itemId === id);
    const output = library.thumbnail(windowView.visibleEpoch, index);
    try {
      output.ensureCurrent(windowView.visibleEpoch);
      window.__libraryContractThumbnailMedia = output.media();
      return { info: output.info(), source: window.__libraryContractThumbnailMedia.snapshot().source,
        row: windowView.rows[index]!.source };
    } finally { window.__troveMedia.releaseReference(output); }
  }, image.itemId);
  expect(actual.row.file).toMatchObject({ hash: image.hash, size: BigInt(image.size) });
  expect(actual.info.file).toEqual({ hash: image.preview.hash, size: BigInt(image.preview.size), mediaType: "image/png" });
  expect(actual.info.representation).toEqual({ tag: "Preview", original: { tag: "Cas", hash: image.hash } });
  expect(actual.source).toMatchObject({ identity: { tag: "Cas", hash: image.preview.hash }, size: BigInt(image.preview.size),
    representation: { tag: "Preview", original: { tag: "Cas", hash: image.hash } }, channel: { tag: "Pinned" } });
  const digest = createHash("sha256");
  let header: Buffer | null = null;
  try {
    for (let offset = 0; offset < Number(image.preview.size); offset += 65_536) {
      const values = await page.evaluate(async ({ offset, length }) => {
        const media = window.__libraryContractThumbnailMedia!;
        const task = media.readAt(media.snapshot().generation, BigInt(offset), length, "Visible");
        try {
          const buffer = await task.wait();
          try { const bytes = new Uint8Array(length); buffer.copyInto(bytes); return Array.from(bytes); } finally { window.__troveMedia.releaseReference(buffer); }
        } finally { window.__troveMedia.releaseReference(task); }
      }, { offset, length: Math.min(65_536, Number(image.preview.size) - offset) });
      const bytes = Buffer.from(values);
      expect(bytes.length).toBe(Math.min(65_536, Number(image.preview.size) - offset));
      header ??= bytes.subarray(0, 24);
      digest.update(bytes);
    }
  } finally {
    // Borrowed handle to the same Media: the real thumbnail renderer owns close.
    await page.evaluate(() => { if (window.__libraryContractThumbnailMedia) window.__troveMedia.releaseReference(window.__libraryContractThumbnailMedia);
    window.__libraryContractThumbnailMedia = null; });
  }
  expect(digest.digest("hex")).toBe(image.preview.sha256);
  expect(header!.subarray(0, 8).toString("hex")).toBe("89504e470d0a1a0a");
  expect({ width: header!.readUInt32BE(16), height: header!.readUInt32BE(20) }).toEqual(image.preview.pixels);

  const pixels = await page.getByTestId(`library-item-${image.itemId}`).evaluate(async (row, encoded) => {
    const canvas = row.querySelector<HTMLCanvasElement>(".library-thumbnail-layer canvas")!;
    const context = canvas.getContext("2d")!;
    // Decode a separate, hash-checked fixture PNG, not bytes from the Media under
    // assertion. This compares rendered pixels; it is not process memory evidence.
    const bytes = Uint8Array.from(atob(encoded), character => character.charCodeAt(0));
    const bitmap = await createImageBitmap(new Blob([bytes], { type: "image/png" }), {
      imageOrientation: "from-image", premultiplyAlpha: "premultiply", colorSpaceConversion: "default",
    });
    const expected = new OffscreenCanvas(canvas.width, canvas.height);
    try {
      const reference = expected.getContext("2d", { alpha: true, colorSpace: "srgb" })!;
      reference.drawImage(bitmap, 0, 0, canvas.width, canvas.height);
      const points = [[.2, .2], [.5, .5], [.8, .8], [.2, .8]].map(([x, y]) => ({
        x: Math.min(canvas.width - 1, Math.floor(canvas.width * x!)), y: Math.min(canvas.height - 1, Math.floor(canvas.height * y!)),
      }));
      const rect = canvas.getBoundingClientRect();
      return { actual: points.map(({ x, y }) => Array.from(context.getImageData(x, y, 1, 1).data)),
        expected: points.map(({ x, y }) => Array.from(reference.getImageData(x, y, 1, 1).data)),
        width: canvas.width, height: canvas.height, connected: canvas.isConnected,
        front: document.elementFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2) === canvas };
    } finally { bitmap.close(); expected.width = 0; expected.height = 0; }
  }, oracle.toString("base64"));
  expect(pixels.connected).toBe(true);
  expect(pixels.front).toBe(true);
  expect(pixels.width).toBeGreaterThan(0);
  expect(pixels.height).toBeGreaterThan(0);
  expect(pixels.actual).toEqual(pixels.expected);
}

export async function assertThumbnailDrain(page: Page): Promise<void> {
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().thumbnails)).toMatchObject({
    stopped: true, mounts: 0, layers: [], draining: 0, unused: 0, windowClosing: false,
    closeReport: { firstError: null, cleanupErrors: [], operationSettled: true, mediaDrained: true },
    firstPlatformError: null, cleanupErrors: [], omittedCleanupErrors: 0,
  });
  expect(await page.locator(".library-thumbnail-layer").count()).toBe(0);
  const closed = await page.evaluate(() => window.__troveLibrary.inspect().thumbnails!.lastClosed);
  expect(closed.length).toBeGreaterThan(0);
  for (const layer of closed) {
    expect(layer).toMatchObject({ attached: false, visible: false,
      renderer: { closed: true, canvas: { attached: false, width: 0, height: 0 }, counters: { activeDecodes: 0 } },
      media: { phase: "Closed", closeResult: { firstError: null, cleanupErrors: [], omittedCleanupErrors: 0 },
        budget: { compressedBytes: 0n, decodedBytes: 0n, inFlight: 0, resources: 0 } },
    });
  }
}
