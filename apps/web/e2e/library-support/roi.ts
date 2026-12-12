import { createHash } from "node:crypto";
import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { promisify } from "node:util";
import { expect } from "playwright/test";
import type { Page } from "playwright/test";
import type { TroveMediaSession } from "@trove/media-ui/bindings";
import type {} from "../../src/library/evidence.ts";
import { libraryOpened } from "./browser.ts";

interface Pixel { x: number; y: number; rgba: [number, number, number, number] }
export interface RoiView {
  cssWidth: number; cssHeight: number; zoom: number; centerX: number; centerY: number;
  region: { x: number; y: number; width: number; height: number };
  pixels: { width: number; height: number };
  hash: string; sha256: string; size: string; holdRange: string; samples: Pixel[];
  detailMarker: { x: number; y: number }; previewMarker: { x: number; y: number }; minimumDelta: number;
}
export interface RoiImage {
  itemId: string; parentItemId: string; hash: string; size: string;
  metadata: { storedWidth: number; storedHeight: number; exifOrientation: number; orientedWidth: number; orientedHeight: number };
  preview: Pick<RoiView, "hash" | "sha256" | "size" | "pixels">;
  views: [RoiView, RoiView];
}
export interface RoiInput {
  url: string; workspaceId: string; token: string;
  giant: RoiImage; oriented: RoiImage[];
  replaceCommand: string[]; restoreCommand: string[];
}
declare global { interface Window { __libraryContractHashMedia: TroveMediaSession | null } }

/** Coordinator-provisioned production Items and independently measured PNG/pixel oracles. */
export function roiInput(): RoiInput {
  const path = process.env.TROVE_LIBRARY_ROI_INPUT;
  const token = process.env.TROVE_LIBRARY_TOKEN;
  if (!path || !token) throw new Error("Library derivation ROI requires a prepared production image receipt and private Library token.");
  const input = JSON.parse(readFileSync(path, "utf8")) as Omit<RoiInput, "token">;
  const hash = (value: unknown) => typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
  const positive = (value: unknown) => typeof value === "number" && Number.isInteger(value) && value > 0;
  const command = (value: unknown): value is string[] => Array.isArray(value) && value.length > 0 && value.every(x => typeof x === "string" && x.length > 0);
  const image = (value: RoiImage) => {
    if (!value || !value.itemId || !value.parentItemId || !hash(value.hash) || !/^\d+$/.test(value.size)
      || BigInt(value.size) <= 0n || !value.metadata || !positive(value.metadata.orientedWidth) || !positive(value.metadata.orientedHeight)
      || !Array.isArray(value.views) || value.views.length !== 2) throw new Error("ROI input requires real source metadata and two measured views.");
    const preview = value.preview;
    if (!preview || !hash(preview.hash) || !hash(preview.sha256) || !/^\d+$/.test(preview.size)
      || BigInt(preview.size) <= 24n || BigInt(preview.size) > 8_388_608n || !preview.pixels
      || !positive(preview.pixels.width) || !positive(preview.pixels.height) || Math.max(preview.pixels.width, preview.pixels.height) > 1024)
      throw new Error("Preview requires independent measured CAS BLAKE3, full PNG SHA256, size and dimensions.");
    for (const view of value.views) {
      if (!positive(view.cssWidth) || !positive(view.cssHeight) || view.cssWidth > 1600 || view.cssHeight > 1200
        || !Number.isFinite(view.zoom) || view.zoom < 1 || view.zoom > 8 || (view.zoom - 1) * 4 % 1 !== 0
        || ![view.centerX, view.centerY].every(x => Number.isFinite(x) && x >= 0 && x <= 1 && Math.abs(x * 100 - Math.round(x * 100)) < 1e-8)
        || !view.region || !positive(view.region.width) || !positive(view.region.height)
        || !view.pixels || !positive(view.pixels.width) || !positive(view.pixels.height) || Math.max(view.pixels.width, view.pixels.height) > 2048
        || !hash(view.hash) || !hash(view.sha256) || !/^\d+$/.test(view.size) || BigInt(view.size) <= 24n || BigInt(view.size) > 8_388_608n
        || !/^bytes=\d+-\d+$/.test(view.holdRange) || !Array.isArray(view.samples) || view.samples.length < 2 || view.samples.length > 32
        || !view.detailMarker || !view.previewMarker || !Number.isFinite(view.minimumDelta) || view.minimumDelta < 32) throw new Error("ROI oracle must bound actual viewport, region, PNG, Range and distinguishing detail pixels.");
      for (const pixel of view.samples) {
        if (!Number.isInteger(pixel.x) || !Number.isInteger(pixel.y) || pixel.x < 0 || pixel.y < 0 || pixel.x >= view.pixels.width || pixel.y >= view.pixels.height
          || !Array.isArray(pixel.rgba) || pixel.rgba.length !== 4 || !pixel.rgba.every(x => Number.isInteger(x) && x >= 0 && x <= 255)) throw new Error("Invalid bounded pixel oracle.");
      }
    }
    if (value.views[0].hash === value.views[1].hash) throw new Error("The two views must have distinct measured content.");
  };
  if (!input || !input.workspaceId || !command(input.replaceCommand) || !command(input.restoreCommand)) throw new Error("Missing real Item update/restore commands.");
  const url = new URL(input.url);
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash || url.pathname !== "/") throw new Error("Expected a direct production HTTP(S) origin.");
  image(input.giant);
  if (BigInt(input.giant.size) < 200_000_000n) throw new Error("The giant TIFF contract requires the actual approximately 201 MB source.");
  if (!Array.isArray(input.oriented) || input.oriented.length !== 4) throw new Error("Provide actual EXIF orientations 5, 6, 7 and 8.");
  for (const value of input.oriented) image(value);
  if (input.oriented.map(x => x.metadata.exifOrientation).sort().join() !== "5,6,7,8") throw new Error("The orientation cases must cover 5 through 8 exactly.");
  if (!input.giant.views.some(view => Math.max(view.pixels.width, view.pixels.height) > 1024)) throw new Error("A real output above 1024 pixels is required to cover image session Fit then Detail.");
  return { ...input, token };
}

export async function openRoiOriginal(page: Page, image: RoiImage, giant: boolean): Promise<void> {
  await libraryOpened(page);
  await page.evaluate(parent => window.__troveLibrary.library()!.showDirectory(parent), image.parentItemId);
  await expect.poll(() => page.evaluate(id => {
    const file = window.__troveLibrary.inspect().snapshot?.entries.find(entry => entry.itemId === id)?.file;
    return file && { hash: file.hash, size: file.size.toString() };
  }, image.itemId)).toEqual({ hash: image.hash, size: image.size });
  await page.getByTestId(`library-item-${image.itemId}`).getByRole("button").click();
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", giant ? "DerivativeRequired" : "Submitted");
  await page.getByTestId("library-preview").click();
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().image?.preview?.visible), { timeout: 240_000 }).toBe(true);
  const actual = await page.evaluate(() => window.__troveLibrary.inspect().image!);
  expect(actual.snapshot.originalMetadata).toEqual(image.metadata);
  expect(actual.preview!.info.original.hash).toBe(image.hash);
  expect(actual.preview!.info.original.size).toBe(BigInt(image.size));
  expect(actual.originalDrainStarted).toBe(true);
  expect(actual.original.phase).toBe("Closed");
  expect(actual.original.budget).toMatchObject({ resources: 0, inFlight: 0, compressedBytes: 0n, decodedBytes: 0n });
  expect(Math.max(actual.preview!.info.outputPixels.width, actual.preview!.info.outputPixels.height)).toBeLessThanOrEqual(1024);
  expect(actual.preview!.info.output.hash).toBe(image.preview.hash);
  expect(actual.preview!.info.output.size).toBe(BigInt(image.preview.size));
  expect(actual.preview!.info.outputPixels).toEqual(image.preview.pixels);
  await hashRoiOutput(page, image.preview, "Preview");
}

export async function setRoiView(page: Page, view: RoiView): Promise<bigint> {
  await page.getByLabel("Media viewer", { exact: true }).evaluate((stage, size) => {
    // Exercise the real ResizeObserver and DPR path with a real layout change.
    stage.style.boxSizing = "content-box"; stage.style.width = `${size.width}px`; stage.style.height = `${size.height}px`; stage.style.minHeight = "0"; stage.style.flex = "none";
  }, { width: view.cssWidth, height: view.cssHeight });
  const slider = async (name: string, steps: number) => {
    const control = page.getByRole("slider", { name, exact: true });
    await expect(control).toBeEnabled();
    await control.press("Home");
    for (let index = 0; index < steps; index++) await control.press("ArrowRight");
  };
  await slider("Library image zoom", Math.round((view.zoom - 1) * 4));
  await slider("Library image horizontal", Math.round(view.centerX * 100));
  await slider("Library image vertical", Math.round(view.centerY * 100));
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect().image!.snapshot.viewport)).toMatchObject({ zoom: view.zoom, centerX: view.centerX, centerY: view.centerY });
  const measured = await page.evaluate(() => ({ view: window.__troveLibrary.inspect().image!.snapshot,
    rect: (() => { const r = document.querySelector(".native-surface")!.getBoundingClientRect(); return { width: r.width, height: r.height }; })(), dpr: devicePixelRatio }));
  expect(measured.dpr).toBe(2);
  expect(measured.rect).toEqual({ width: view.cssWidth, height: view.cssHeight });
  expect(measured.view.viewport!.width).toBe(Math.max(1, Math.min(4096, Math.round(measured.rect.width * measured.dpr))));
  expect(measured.view.viewport!.height).toBe(Math.max(1, Math.min(4096, Math.round(measured.rect.height * measured.dpr))));
  return measured.view.viewEpoch;
}

export async function requestRoi(page: Page, view: RoiView) {
  const epoch = await setRoiView(page, view);
  await page.getByTestId("library-detail").click();
  await expect.poll(() => page.evaluate(() => {
    const image = window.__troveLibrary.inspect().image;
    return image?.detail?.visible && image.detail.complete && image.detail.info.detailEpoch === image.snapshot.viewEpoch;
  }), { timeout: 240_000 }).toBe(true);
  const detail = await page.evaluate(() => window.__troveLibrary.inspect().image!.detail!);
  expect(detail.info.detailEpoch).toBe(epoch);
  expect(detail.info.sourceRegion).toEqual(view.region);
  expect(detail.info.outputPixels).toEqual(view.pixels);
  expect(detail.info.output.hash).toBe(view.hash);
  expect(detail.info.output.size).toBe(BigInt(view.size));
  expect(detail.renderer.canvas).toMatchObject({ ...view.pixels, attached: true });
  if (Math.max(view.pixels.width, view.pixels.height) > 1024) {
    expect(detail.renderer.state.submitted?.pass).toBe("Detail");
    expect(detail.renderer.counters.drawSubmissions).toBe(2);
  }
  const pixels = await page.evaluate(samples => window.__troveLibrary.image()!.layer("Detail")!.sample(samples), view.samples);
  expect(pixels).toEqual(view.samples.map(sample => sample.rgba));
  const marker = await page.evaluate(({ detail, preview }) => ({
    detail: window.__troveLibrary.image()!.layer("Detail")!.sample([detail])[0]!,
    preview: window.__troveLibrary.image()!.layer("Preview")!.sample([preview])[0]!,
  }), { detail: view.detailMarker, preview: view.previewMarker });
  expect(Math.max(...marker.detail.slice(0, 3).map((value, index) => Math.abs(value - marker.preview[index]!)))).toBeGreaterThanOrEqual(view.minimumDelta);
  await page.locator(".library-image-stack").scrollIntoViewIfNeeded();
  const dom = await page.evaluate(() => {
    const canvas = document.querySelector<HTMLCanvasElement>('.library-image-layer[data-kind="Detail"] canvas')!;
    const rect = canvas.getBoundingClientRect();
    const clip = document.querySelector(".library-image-stack")!.getBoundingClientRect();
    const x = (Math.max(rect.left, clip.left) + Math.min(rect.right, clip.right)) / 2;
    const y = (Math.max(rect.top, clip.top) + Math.min(rect.bottom, clip.bottom)) / 2;
    return { x: rect.left - clip.left, y: rect.top - clip.top, width: rect.width, height: rect.height,
      clipWidth: clip.width, clipHeight: clip.height, front: document.elementFromPoint(x, y) === canvas };
  });
  for (const key of ["x", "y", "width", "height", "clipWidth", "clipHeight"] as const) expect(dom[key] * 2).toBeCloseTo(detail.placement![key], 1);
  expect(dom.front).toBe(true);
  await hashRoiOutput(page, view);
  return detail;
}

async function hashRoiOutput(page: Page, expected: Pick<RoiView, "sha256" | "size" | "pixels">, kind: "Preview" | "Detail" = "Detail"): Promise<void> {
  await page.evaluate(kind => { window.__libraryContractHashMedia = window.__troveLibrary.image()!.layer(kind)!.output.media(); }, kind);
  const hash = createHash("sha256");
  let header: Buffer | null = null;
  try {
    for (let offset = 0; offset < Number(expected.size); offset += 65_536) {
      const bytes = await page.evaluate(async ({ offset, length }) => {
        const media = window.__libraryContractHashMedia!;
        const task = media.readAt(media.snapshot().generation, BigInt(offset), length, "Visible");
        try { const buffer = await task.wait(); try { const bytes = new Uint8Array(length); buffer.copyInto(bytes); return Array.from(bytes); } finally { window.__troveMedia.releaseReference(buffer); } }
        finally { window.__troveMedia.releaseReference(task); }
      }, { offset, length: Math.min(65_536, Number(expected.size) - offset) });
      const chunk = Buffer.from(bytes);
      if (!header) header = chunk.subarray(0, 24);
      hash.update(chunk);
    }
  } finally {
    // This is another handle to the SAME Media. Its renderer owns close.
    await page.evaluate(() => { if (window.__libraryContractHashMedia) window.__troveMedia.releaseReference(window.__libraryContractHashMedia);
    window.__libraryContractHashMedia = null; });
  }
  expect(hash.digest("hex")).toBe(expected.sha256);
  expect(header!.subarray(0, 8).toString("hex")).toBe("89504e470d0a1a0a");
  expect(header!.readUInt32BE(16)).toBe(expected.pixels.width);
  expect(header!.readUInt32BE(20)).toBe(expected.pixels.height);
}

export async function changeRoiSource(input: RoiInput, replacement: boolean): Promise<void> {
  const [command, ...args] = replacement ? input.replaceCommand : input.restoreCommand;
  try { await promisify(execFile)(command!, args, { timeout: 30_000, maxBuffer: 64 * 1024 }); }
  catch { throw new Error("The real Library derivation Item metadata update failed; inspect the coordinator's private receipt."); }
}
