import { visibleRgbImage } from "./image-product.ts";
import { basename } from "node:path";
import type { Page } from "playwright/test";
import { boot, closed, expect, sample, test } from "./fixtures.ts";

async function chooseSample(page: Page, identity: string): Promise<void> {
  const picker = page.waitForEvent("filechooser");
  await page.getByRole("button", { name: "Open files", exact: true }).click();
  await (await picker).setFiles(sample(identity).path);
}

async function visibleSample(page: Page, identity: string): Promise<void> {
  const video = identity === "video-1080p";
  const name = basename(sample(identity).path);
  await expect(page.getByRole("heading", { level: 1 })).toHaveText(name);
  await expect(page.getByRole("navigation", { name: "Media files" }).locator('[aria-current="true"]')).toContainText(name);
  if (video) {
    const surface = page.locator(".native-surface video");
    await expect(surface).toBeVisible();
    await expect.poll(() => surface.evaluate((element: HTMLVideoElement) =>
      element.readyState >= HTMLMediaElement.HAVE_CURRENT_DATA && element.videoWidth > 0)).toBe(true);
    await expect(page.locator(".native-surface canvas, .native-surface img")).toHaveCount(0);
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
    expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities?.kind)).toBe("Video");
  } else {
    await visibleRgbImage(page);
    await expect(page.locator(".native-surface video")).toHaveCount(0);
  }
  await expect(page.getByRole("button", { name: "Open files", exact: true })).toBeEnabled();
}

for (const direction of [
  { name: "image to video", from: "image-rgb", to: "video-1080p" },
  { name: "video to image", from: "video-1080p", to: "image-rgb" },
]) {
  test(`Open files switches active ${direction.name} after a sidebar reopen`, async ({ page }) => {
    const errors: string[] = [];
    page.on("pageerror", error => errors.push(error.message));
    await boot(page);
    await chooseSample(page, direction.from);
    await visibleSample(page, direction.from);
    await page.getByRole("button", { name: "Close", exact: true }).click();
    await closed(page);
    await page.getByRole("navigation", { name: "Media files" }).getByRole("button").click();
    await visibleSample(page, direction.from);
    if (direction.from === "video-1080p") {
      await page.getByRole("button", { name: "Play", exact: true }).click();
      await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Playing");
      await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().presentedReports))).toBeGreaterThan(0);
    }
    const previousElement = await page.locator(".native-surface canvas, .native-surface video").elementHandle();
    if (!previousElement) throw new Error("The active media surface is missing");
    const previousSession = await page.evaluateHandle(() => window.__troveMedia.session());
    try {
      // Replace a live attachment through the visible picker, without Close.
      await chooseSample(page, direction.to);
      await visibleSample(page, direction.to);
      expect(await previousElement.evaluate(element => ({ connected: element.isConnected, src: element.getAttribute("src") })))
        .toEqual({ connected: false, src: null });
      if (direction.from === "image-rgb") {
        expect(await previousElement.evaluate(element => ({ width: (element as HTMLCanvasElement).width, height: (element as HTMLCanvasElement).height })))
          .toEqual({ width: 0, height: 0 });
      }
      expect(await previousSession.evaluate(async session => {
        if (!session) throw new Error("The previous Rust session is missing");
        const api = (await window.__troveMedia.ready).trove_ffi;
        try { session.snapshot(); return "live"; }
        catch (error) { if (!(error instanceof api.UniffiError)) throw error; return error.errorName; }
      })).toBe("UniffiUseAfterDispose");
      if (direction.to === "video-1080p") {
        await page.getByRole("button", { name: "Play", exact: true }).click();
        await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Playing");
        await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().presentedReports))).toBeGreaterThan(0);
      }
      await expect(page.getByRole("alert")).toHaveCount(0);
      await page.getByRole("button", { name: "Close", exact: true }).click();
      await closed(page);
      expect(errors).toEqual([]);
    } finally {
      await previousElement.dispose();
      await previousSession.dispose();
    }
  });
}

test("replacing failed media preserves its real close error while the new image opens", async ({ page }) => {
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles({ name: "broken.png", mimeType: "image/png", buffer: Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]) });
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Failed");
  expect(await page.evaluate(() => window.__troveMedia.inspect().image!.error?.variant)).toBe("Integrity");
  await chooseSample(page, "image-rgb");
  await visibleSample(page, "image-rgb");
  await expect(page.getByRole("alert")).toContainText("The previous media closed with an error.");
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await closed(page);
  expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBeNull();
});
