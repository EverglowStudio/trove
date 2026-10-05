import assert from "node:assert/strict";
import { createRequire } from "node:module";
import test from "node:test";
import { capturePage } from "../capture.js";

// Reuse the existing browser contract harness and a fresh Chrome profile.
const packagePath = process.env.TROVE_BROWSER_TEST_PACKAGE;
assert.ok(packagePath, "set TROVE_BROWSER_TEST_PACKAGE to the existing Trove apps/web/package.json");
const { chromium } = createRequire(packagePath)("playwright");

test("capturePage falls back after cleaning without changing DOM label precedence", { timeout: 30_000 }, async () => {
  const labels = [
    { alt: " \t\n ", title: "Title must not replace a present alt" },
    { alt: "\u0000\u001f\u007f\u009f", title: "Title must not replace a present alt" },
    { title: " \t\r\n " },
    { title: "\u0000\u001f\u007f\u009f" },
    { alt: "  Primary label  ", title: "Secondary label" },
    { alt: "", title: "  Title label  " },
    {},
    { alt: "🎬".repeat(121) }
  ];
  let browser;
  try {
    browser = await chromium.launch({ channel: "chrome", headless: true });
    const page = await browser.newPage();
    page.setDefaultTimeout(10_000);
    await page.route("**/*", (route) => route.abort());
    await page.setContent("<!doctype html><title>Media label fixture</title><body></body>");
    await page.evaluate((labels) => {
      for (const [index, attributes] of labels.entries()) {
        const video = document.createElement("video");
        video.preload = "none";
        video.src = `https://fixture.invalid/media-${index + 1}.mp4`;
        for (const [name, value] of Object.entries(attributes)) video.setAttribute(name, value);
        document.body.append(video);
      }
    }, labels);

    // Execute the exported scanner against real DOM nodes, as executeScript does.
    const snapshot = await page.evaluate(capturePage);
    assert.deepEqual(snapshot.media, [
      { url: "https://fixture.invalid/media-1.mp4", display_name: "video-1" },
      { url: "https://fixture.invalid/media-2.mp4", display_name: "video-2" },
      { url: "https://fixture.invalid/media-3.mp4", display_name: "video-3" },
      { url: "https://fixture.invalid/media-4.mp4", display_name: "video-4" },
      { url: "https://fixture.invalid/media-5.mp4", display_name: "Primary label" },
      { url: "https://fixture.invalid/media-6.mp4", display_name: "Title label" },
      { url: "https://fixture.invalid/media-7.mp4", display_name: "video-7" },
      { url: "https://fixture.invalid/media-8.mp4", display_name: "🎬".repeat(120) }
    ]);
    assert.equal(snapshot.title, "Media label fixture");
  } finally {
    await browser?.close();
  }
});
