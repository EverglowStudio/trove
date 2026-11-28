import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { preparePageCapture, scannerFor } from "../../../../browser-helper/extension/page-capture.js";

// Use the production scanner and envelope builder in a fresh Chrome profile.
// The test owns both the page and the media origin. No browser session is read.
const { chromium } = createRequire(process.env.TROVE_BROWSER_TEST_PACKAGE)("playwright");
const url = new URL("/page", process.argv[2]);
assert.equal(url.hostname, "127.0.0.1");
const browser = await chromium.launch({ channel: "chrome", headless: true });
try {
  const page = await browser.newPage();
  await page.route("**/*", (route) => route.request().url() === url.href
    ? route.fulfill({ contentType: "text/html", body: '<title>Local capture fixture</title><video preload="none" src="/file" title="capture.bin"></video>' })
    : route.abort());
  await page.goto(url.href);
  const snapshot = await page.evaluate(scannerFor(url.href));
  assert.equal(snapshot.media.length, 1);
  const capture = preparePageCapture(snapshot, snapshot.media, { media: [[]], page: [] });
  process.stdout.write(JSON.stringify(capture));
} finally {
  await browser.close();
}
