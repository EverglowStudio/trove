import { boot, closeVideo, expect, observeObjects, openChannel, sameVideo, test } from "./video-fixtures.ts";

test("long pause over 300 real seconds renews and presents the following GOP", async ({ page, videoServer }, info) => {
  // This is a separate long-running contract. The Web host's 18 timeouts are unchanged.
  test.setTimeout(380_000);
  await observeObjects(page);
  await boot(page);
  await openChannel(page, videoServer.select("video-1080p"));
  const first = videoServer.rows.length;
  const paused = Date.now();
  videoServer.expireAfter(300_000);
  while (Date.now() - paused < 301_000) await page.waitForTimeout(1_000);
  const elapsed = Date.now() - paused;
  expect(elapsed).toBeGreaterThan(300_000);
  expect(await page.evaluate(() => window.__videoContractElement.paused)).toBe(true);
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.seamlessRenewal)).toBe("Supported");
  await expect.poll(() => page.evaluate(() => window.__videoContractElement.currentTime)).toBeGreaterThan(2.5);
  await sameVideo(page);
  expect(videoServer.rows.slice(first).some(row => row.status === 401)).toBe(true);
  await info.attach("real-pause-renewal.json", { body: JSON.stringify({ pausedMs: elapsed, requests: videoServer.rows.slice(first) }, null, 2), contentType: "application/json" });
  await closeVideo(page);
});
