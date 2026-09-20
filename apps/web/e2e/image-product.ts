import type { Page } from "playwright/test";
import { expect } from "./fixtures.ts";

/** Real M08 canvas, typed state and M02 quadrant pixels; no synthetic Opened. */
export async function visibleRgbImage(page: Page): Promise<void> {
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Submitted");
  const canvas = page.locator(".native-surface > canvas");
  await expect(canvas).toBeVisible();
  await expect.poll(() => canvas.evaluate((element: HTMLCanvasElement) => element.width > 0 && element.height > 0)).toBe(true);
  const observation = await page.evaluate(() => {
    const image = window.__troveMedia.inspect().image!;
    const canvas = document.querySelector<HTMLCanvasElement>(".native-surface > canvas")!;
    const context = canvas.getContext("2d")!;
    return { current: image.submitted?.generation === image.generation, metadata: image.metadata,
      mediaCapabilities: window.__troveMedia.session()!.snapshot().capabilities,
      pixels: [[.25, .25], [.75, .25], [.25, .75], [.75, .75]].map(([x, y]) =>
        Array.from(context.getImageData(Math.floor(canvas.width * x!), Math.floor(canvas.height * y!), 1, 1).data)) };
  });
  expect(observation.current).toBe(true);
  expect(observation.metadata).toMatchObject({ width: 1024, height: 768, frameCount: 1 });
  expect(observation.mediaCapabilities).toBeNull();
  const expected = [[220, 32, 32, 255], [32, 200, 32, 255], [32, 64, 220, 255], [230, 210, 32, 255]];
  for (const [i, pixel] of observation.pixels.entries()) for (const [channel, value] of pixel.entries()) {
    expect(Math.abs(value - expected[i]![channel]!)).toBeLessThanOrEqual(3);
  }
}
