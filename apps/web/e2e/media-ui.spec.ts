import { boot, closed, expect, sample, test } from "./fixtures.ts";
import type {} from "../src/images/evidence.ts";
import type {} from "../src/reader/evidence.ts";

const colors = [[220, 32, 32, 255], [32, 200, 32, 255], [32, 64, 220, 255], [230, 210, 32, 255]];
const closedThumbnail = {
  compressed: "0", decoded: "0", resources: 0, inFlight: 0,
  closeResult: { firstError: null, cleanupErrors: [], omittedCleanupErrors: 0 },
};

for (const identity of ["image-rgb", "image-orientation", "image-alpha", "image-icc"]) {
  test(`${identity}: real canvas pixels, source-only image, viewport and close`, async ({ page }, info) => {
    await boot(page);
    await page.getByLabel("Choose media files").setInputFiles(sample(identity).path);
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Submitted");
    const state = await page.evaluate(() => window.__troveMedia.inspect());
    expect(state.route).toBe("image");
    expect(state.phase).toBe("Opening");
    expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities)).toBeNull();
    await expect(page.locator(".native-surface video")).toHaveCount(0);
    const pixels = await page.evaluate(() => window.__troveImages!.pixels());
    if (identity === "image-alpha") {
      for (const [index, pixel] of pixels.entries()) expect(Math.abs(pixel[3]! - [0, 64, 128, 255][index]!)).toBeLessThanOrEqual(1);
    } else {
      const expected = identity === "image-orientation" ? [colors[2]!, colors[0]!, colors[3]!, colors[1]!] : colors;
      for (const [index, pixel] of pixels.entries()) for (const [channel, value] of pixel.entries()) {
        expect(Math.abs(value - expected[index]![channel]!)).toBeLessThanOrEqual(identity === "image-orientation" ? 18 : 3);
      }
    }
    if (identity === "image-orientation") expect(state.image?.metadata).toMatchObject({ width: 360, height: 640 });
    await page.getByLabel("Image zoom", { exact: true }).focus();
    await page.getByLabel("Image zoom", { exact: true }).press("ArrowRight");
    await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().image?.viewport?.zoom)).toBe(1.25);
    await page.getByRole("button", { name: "Fit image", exact: true }).click();
    await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().image?.viewport?.zoom)).toBe(1);
    await page.screenshot({ path: info.outputPath(`${identity}.png`) });
    await page.getByRole("button", { name: "Close", exact: true }).click();
    await closed(page);
    await expect(page.locator(".file-thumbnail canvas")).toHaveCount(0);
  });
}

test.describe("high-DPI image presentation", () => {
  test.use({ deviceScaleFactor: 2, viewport: { width: 1820, height: 960 } });

  test("DPR2 maps real backing pixels to CSS, pans only overflowing content and drains", async ({ page }, info) => {
    await boot(page);
    await page.getByLabel("Choose media files").setInputFiles(sample("image-orientation").path);
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Submitted");
    const zoom = page.getByLabel("Image zoom", { exact: true });
    const vertical = page.getByLabel("Image vertical position", { exact: true });
    const capture = (stage: string) => page.evaluate(stage => {
      const state = window.__troveMedia.inspect().image!;
      const canvas = document.querySelector<HTMLCanvasElement>(".native-surface > canvas")!;
      const mount = canvas.parentElement!;
      const rect = (element: HTMLElement) => {
        const { x, y, width, height, right, bottom } = element.getBoundingClientRect();
        return { x, y, width, height, right, bottom };
      };
      const css = rect(canvas);
      const points = [[.25, .25], [.75, .25], [.25, .75], [.75, .75]];
      return { stage, dpr: devicePixelRatio, generation: state.generation.toString(), viewport: state.viewport,
        current: state.phase === "Submitted" && state.submitted?.generation === state.generation,
        backing: { width: canvas.width, height: canvas.height }, css, mount: rect(mount),
        scrollHeight: mount.scrollHeight, gridRows: getComputedStyle(mount).gridTemplateRows,
        pixels: points.map(([x, y]) => Array.from(canvas.getContext("2d")!.getImageData(
          Math.floor(canvas.width * x!), Math.floor(canvas.height * y!), 1, 1).data)),
        exposed: points.map(([x, y]) => document.elementFromPoint(css.x + css.width * x!, css.y + css.height * y!) === canvas) };
    }, stage);
    const observations: Array<Awaited<ReturnType<typeof capture>>> = [];
    const observe = async (stage: string, value: number, centerY: number) => {
      await expect.poll(() => page.evaluate(({ value, centerY }) => {
        const state = window.__troveMedia.inspect().image;
        return state?.phase === "Submitted" && state.submitted?.generation === state.generation
          && state.submitted?.pass === (value === 1 ? "Fit" : "Detail")
          && state.viewport?.zoom === value && state.viewport?.centerY === centerY;
      }, { value, centerY })).toBe(true);
      const observation = await capture(stage);
      observations.push(observation);
      expect(observation.dpr).toBe(2);
      expect(observation.current).toBe(true);
      expect(observation.css.width * observation.dpr).toBeCloseTo(observation.backing.width, 2);
      expect(observation.css.height * observation.dpr).toBeCloseTo(observation.backing.height, 2);
      expect(observation.css.x).toBeGreaterThanOrEqual(observation.mount.x - .5);
      expect(observation.css.y).toBeGreaterThanOrEqual(observation.mount.y - .5);
      expect(observation.css.right).toBeLessThanOrEqual(observation.mount.right + .5);
      expect(observation.css.bottom).toBeLessThanOrEqual(observation.mount.bottom + .5);
      expect(observation.scrollHeight).toBeLessThanOrEqual(Math.ceil(observation.mount.height));
      expect(observation.exposed).toEqual([true, true, true, true]);
      return observation;
    };
    const expectPixels = (pixels: number[][], expected: number[][]) => {
      for (const [index, pixel] of pixels.entries()) for (const [channel, value] of pixel.entries()) {
        expect(Math.abs(value - expected[index]![channel]!)).toBeLessThanOrEqual(18);
      }
    };
    try {
      for (let step = 0; step < 4; step++) await zoom.press("ArrowRight");
      await vertical.press("Home");
      const fullTop = await observe("2x Home", 2, 0);
      expect(fullTop.viewport!.height).toBeGreaterThanOrEqual(1280);
      expect(fullTop.backing).toEqual({ width: 720, height: 1280 });
      expectPixels(fullTop.pixels, [colors[2]!, colors[0]!, colors[3]!, colors[1]!]);
      await vertical.press("End");
      const fullBottom = await observe("2x End", 2, 1);
      expect(fullBottom.backing).toEqual(fullTop.backing);
      expect(fullBottom.pixels).toEqual(fullTop.pixels);
      await page.screenshot({ path: info.outputPath("dpr2-full-image.png") });

      for (let step = 0; step < 8; step++) await zoom.press("ArrowRight");
      await vertical.press("Home");
      const croppedTop = await observe("4x Home", 4, 0);
      expect(croppedTop.backing.height).toBeLessThan(2560);
      expectPixels(croppedTop.pixels, [colors[2]!, colors[0]!, colors[2]!, colors[0]!]);
      await page.screenshot({ path: info.outputPath("dpr2-pan-top.png") });
      await vertical.press("End");
      const croppedBottom = await observe("4x End", 4, 1);
      expect(croppedBottom.backing).toEqual(croppedTop.backing);
      expectPixels(croppedBottom.pixels, [colors[3]!, colors[1]!, colors[3]!, colors[1]!]);
      expect(croppedBottom.pixels).not.toEqual(croppedTop.pixels);
      await page.screenshot({ path: info.outputPath("dpr2-pan-bottom.png") });

      await page.getByRole("button", { name: "Fit image", exact: true }).click();
      const fit = await observe("Fit", 1, .5);
      expect(fit.backing).toEqual({ width: 360, height: 640 });
      expectPixels(fit.pixels, [colors[2]!, colors[0]!, colors[3]!, colors[1]!]);
      await page.getByRole("button", { name: "Close", exact: true }).click();
      await closed(page);
      expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBeNull();
      await expect(page.locator(".native-surface > canvas, .file-thumbnail canvas")).toHaveCount(0);
      await expect.poll(() => page.evaluate(() => window.__troveUi.thumbnails())).toMatchObject({ retained: 0, draining: 0, working: false, failure: null });
      for (const budget of await page.evaluate(() => window.__troveUi.thumbnails().lastClosed)) {
        expect(budget).toEqual(closedThumbnail);
      }
    } finally {
      await info.attach("dpr2-presentation.json", { body: JSON.stringify(observations), contentType: "application/json" });
    }
  });
});

test("GIF clock draws frame-specific pixels and direct replacement drains old pixels", async ({ page }, info) => {
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles(sample("image-animation").path);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Submitted");
  await page.getByRole("button", { name: "Play animation", exact: true }).click();
  const observations: Array<{ frame: number; pixel: number[] }> = [];
  for (let step = 0; step < 4; step++) {
    const previous = observations.at(-1)?.frame ?? 0;
    await expect.poll(async () => {
      const value = await page.evaluate(previous => {
        const state = window.__troveMedia.inspect().image;
        const canvas = document.querySelector<HTMLCanvasElement>(".native-surface > canvas");
        if (!state || state.phase !== "Submitted" || state.submitted?.generation !== state.generation || !canvas) return null;
        const frame = state.submitted.frameIndex;
        if (!frame || frame === previous) return null;
        // The media corpus draws a white 24px marker at x=frame*16, y=108 in the 384x216 GIF.
        // State and actual pixel are read synchronously within the same browser task.
        const pixel = Array.from(canvas.getContext("2d")!.getImageData(
          Math.floor((frame * 16 + 12) / 384 * canvas.width), Math.floor(120 / 216 * canvas.height), 1, 1).data);
        return { frame, pixel };
      }, previous);
      if (value) observations[step] = value;
      return value !== null;
    }).toBe(true);
    for (const value of observations[step]!.pixel) expect(value).toBeGreaterThanOrEqual(245);
  }
  await info.attach("gif-pixels.json", { body: JSON.stringify(observations), contentType: "application/json" });
  await page.locator(".native-surface > canvas").evaluate(node => node.setAttribute("data-old-gif", "true"));
  await page.getByLabel("Choose media files").setInputFiles(sample("image-orientation").path);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Submitted");
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().image?.metadata?.width)).toBe(360);
  await expect(page.locator("[data-old-gif]")).toHaveCount(0);
  await page.screenshot({ path: info.outputPath("replacement-orientation.png") });
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
});

test("selected files paginate with at most four real thumbnail surfaces", async ({ page }) => {
  await boot(page);
  const settled = async (retained: number, retired: number) => {
    await expect(page.locator(".file-thumbnail canvas")).toHaveCount(retained);
    await expect.poll(() => page.evaluate(() => window.__troveUi.thumbnails())).toMatchObject({
      retained, draining: 0, working: false, failure: null,
      lastClosed: Array.from({ length: retired }, () => closedThumbnail),
    });
  };
  const picker = page.getByLabel("Choose media files");
  const rows = page.getByRole("navigation", { name: "Media files", exact: true }).getByRole("button");
  await picker.setInputFiles(["image-rgb", "image-orientation", "image-alpha", "image-icc", "image-animation"].map(id => sample(id).path));
  await expect(rows).toHaveCount(4);
  await settled(4, 0);
  await page.getByRole("button", { name: "Next files", exact: true }).click();
  await expect(rows).toHaveCount(1);
  await settled(1, 4);
  await page.getByRole("button", { name: "Previous files", exact: true }).click();
  await settled(4, 1);

  await expect(page.getByRole("button", { name: "Open files", exact: true })).toBeEnabled();
  // The archive occupies its visible position. The fifth image belongs to the next page.
  await picker.setInputFiles(["image-rgb", "comic-cbz", "image-alpha", "image-icc", "image-animation"].map(id => sample(id).path));
  await expect(rows).toHaveCount(4);
  await settled(3, 4);
  await expect(rows.nth(1).locator("canvas")).toHaveCount(0);
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
  await settled(0, 3);
});

test("CBZ: natural index, real oriented pages, double/RTL/strip, broken page and drain", async ({ page }, info) => {
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles(sample("comic-cbz").path);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.pages[0]?.image?.phase)).toBe("Submitted");
  expect(await page.evaluate(() => window.__troveMedia.inspect().comic!.index!.pages.map(page => page.name))).toEqual(
    ["page-1.png", "page-2.jpg", "page-3-broken.png", "page-10.png"]);
  await page.getByLabel("Reading layout").selectOption("DoublePage");
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.pages.filter(page => page.image?.phase === "Submitted").length)).toBe(2);
  await page.getByLabel("Reading direction").selectOption("RightToLeft");
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.reader?.visible)).toEqual([1, 0]);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.pages[0]?.image?.metadata)).toMatchObject({ width: 360, height: 640 });
  await page.screenshot({ path: info.outputPath("real-cbz-rtl-spread.png") });
  await page.getByRole("button", { name: "Next page", exact: true }).click();
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.pages.find(page => page.rank === 2)?.error)).toBeTruthy();
  await page.getByRole("button", { name: "Previous page", exact: true }).click();
  await page.getByLabel("Reading layout").selectOption("VerticalStrip");
  await page.getByLabel("Comic pages").hover();
  await page.mouse.wheel(0, 500);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().comic?.reader?.visible.length)).toBeGreaterThan(1);
  expect(await page.locator(".comic-page").count()).toBeLessThanOrEqual(3);
  await page.screenshot({ path: info.outputPath("real-cbz-strip.png") });
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
  expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBeNull();
});

for (const fixture of [
  { file: "rar5.rar", sha: "93fd366be38f8d06aaf245b820150a01c450ae706f8cf714aa1c58d269c6aede" },
  { file: "7zip.7z", sha: "2e3d18828cbcdda1891f8ca287d4ec93cddc0051d2bfb1f9dbe19d92582a6200" },
]) {
  test(`Web reports genuine ${fixture.file} as typed Unsupported before video attachment`, async ({ page }) => {
    const { readFileSync } = await import("node:fs");
    const { join } = await import("node:path");
    const { createHash } = await import("node:crypto");
    const root = process.env.TROVE_M11_NATIVE_ARCHIVES;
    if (!root) throw new Error("Set TROVE_M11_NATIVE_ARCHIVES to the fixed Komga archives; no substitute archives are created.");
    const path = join(root, fixture.file);
    expect(createHash("sha256").update(readFileSync(path)).digest("hex")).toBe(fixture.sha);
    await boot(page);
    await page.getByLabel("Choose media files").setInputFiles(path);
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Unsupported");
    expect(await page.evaluate(async () => {
      const api = await window.__troveMedia.ready;
      const error = window.__troveMedia.inspect().comic!.error;
      return { declared: error instanceof api.ComicError, variant: error?.variant,
        capabilities: window.__troveMedia.session()!.snapshot().capabilities };
    })).toEqual({ declared: true, variant: "Unsupported", capabilities: null });
    await expect(page.locator(".native-surface video, .native-surface canvas")).toHaveCount(0);
    await page.getByRole("button", { name: "Close", exact: true }).click();
    await closed(page);
  });
}

test("video controls consume real audio/subtitle/rate/seek observations", async ({ page }, info) => {
  const { webVtt } = await import("./video-fixtures.ts");
  await boot(page);
  const movie = sample("video-tracks");
  await page.getByLabel("Choose media files").setInputFiles([
    { name: "tracks.mkv", mimeType: "video/x-matroska", buffer: movie.data },
    { name: "captions.vtt", mimeType: "text/vtt", buffer: Buffer.from(webVtt()) },
  ]);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
  const audio = await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.tracks.filter(track => track.kind === "Audio"));
  expect(audio).toHaveLength(2);
  await page.getByLabel("Audio track", { exact: true }).selectOption(audio[1]!.id);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().observedAudioTrack)).toBe(audio[1]!.id);
  await expect(page.getByLabel("Subtitles", { exact: true }).locator("option")).toHaveCount(2);
  await page.getByLabel("Subtitles", { exact: true }).selectOption("subtitle:sidecar:0");
  await page.getByLabel("Playback speed").selectOption("2");
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().observedRate)).toBe(2);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().observedSubtitleTrack)).toBe("subtitle:sidecar:0");
  await expect.poll(() => page.evaluate(() => Array.from(document.querySelector("video")!.textTracks).some(track => track.mode === "showing" && (track.activeCues?.length ?? 0) > 0))).toBe(true);
  await page.screenshot({ path: info.outputPath("video-visible-captions.png") });
  await page.getByRole("button", { name: "Pause", exact: true }).click();
  await page.getByLabel("Seek", { exact: true }).focus();
  await page.getByLabel("Seek", { exact: true }).press("Home");
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().desired.seekUs)).toBe(0n);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().phase)).not.toBe("Seeking");
  await page.getByLabel("Seek", { exact: true }).press("ArrowRight");
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().desired.seekUs)).toBe(50_000n);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().phase)).not.toBe("Seeking");
  const landed = await page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().observedPositionUs));
  expect(landed).toBeGreaterThanOrEqual(40_000);
  expect(landed).toBeLessThan(100_000);
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
});
