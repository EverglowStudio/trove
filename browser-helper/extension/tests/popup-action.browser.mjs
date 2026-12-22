import assert from "node:assert/strict";
import { cp, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

const { chromium } = createRequire(process.env.TROVE_BROWSER_TEST_PACKAGE)("playwright");

for (const screen of ["1440x1000", "800x600"]) {
  test(`native Chrome action popup fits the available area on ${screen}`, { timeout: 30_000 }, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "trove-action-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const source = new URL("../", import.meta.url);
    await cp(source, dir, { recursive: true, filter: (path) => !path.endsWith("/tests") && !path.endsWith("/fixtures") });
    const { action, name, version } = JSON.parse(await readFile(new URL("manifest.json", source)));
    // No background worker, native messaging, host permissions or user profile.
    await writeFile(join(dir, "manifest.json"), JSON.stringify({
      manifest_version: 3, action, name, version, permissions: ["storage", "scripting"]
    }));
    await writeFile(join(dir, "driver.html"), "<!doctype html><title>Action fixture</title>");
    const context = await chromium.launchPersistentContext("", {
      channel: "chrome", headless: true, viewport: null, ignoreDefaultArgs: ["--disable-extensions"],
      args: [`--screen-info={${screen}}`, "--enable-unsafe-extension-debugging", "--host-resolver-rules=MAP * ~NOTFOUND"]
    });
    try {
      const cdp = await context.browser().newBrowserCDPSession();
      const driver = context.pages()[0];
      driver.setDefaultTimeout(5000);
      await driver.goto("chrome://extensions/");
      await driver.evaluate(() => chrome.developerPrivate.updateProfileConfiguration({ inDeveloperMode: true }));
      const { id } = await cdp.send("Extensions.loadUnpacked", { path: dir });
      await driver.goto(`chrome-extension://${id}/driver.html`);
      await driver.evaluate(async () => {
        await chrome.action.openPopup();
        const popup = chrome.extension.getViews({ type: "popup" })[0];
        const tab = { id: 1, url: "https://capture.invalid/items", title: "Action fixture" };
        popup.chrome.tabs.query = async () => [tab];
        popup.chrome.runtime.sendMessage = async () => ({});
        popup.chrome.scripting.executeScript = async () => [{ result: {
          items: Array.from({ length: 128 }, (_, i) => ({
            id: String(i), url: `${tab.url}/${i}`, kind: "image", displayName: `Image ${i}`
          }))
        } }];
        popup.document.getElementById("ui-rescan-page").click();
      });
      await driver.waitForFunction(() =>
        chrome.extension.getViews({ type: "popup" })[0].document.querySelectorAll(".media-tile").length === 128);
      const actual = await driver.evaluate(() => {
        const popup = chrome.extension.getViews({ type: "popup" })[0];
        const el = (selector) => popup.document.querySelector(selector);
        const gauge = popup.document.createElement("div");
        gauge.style.cssText = "position:fixed;visibility:hidden;overflow:scroll;width:100px;height:100px";
        popup.document.body.append(gauge);
        const gutter = gauge.offsetWidth - gauge.clientWidth;
        gauge.remove();
        const scroll = el(".capture-scroll");
        scroll.scrollTop = scroll.scrollHeight;
        const rect = (selector) => el(selector).getBoundingClientRect();
        return {
          width: popup.innerWidth, height: popup.innerHeight, gutter,
          requested: rect("html").width,
          last: rect(".media-tile:last-child").bottom, footer: rect("footer").top,
          bodyHeight: rect("body").height, bodyWidth: rect("body").width
        };
      });
      assert.equal(actual.requested, 580);
      if (screen === "1440x1000") {
        assert.equal(actual.width, actual.requested);
        assert.equal(actual.height, 600);
      } else {
        // Chrome may reserve one native scrollbar on a height-constrained screen.
        assert.ok([actual.requested, actual.requested + actual.gutter].includes(actual.width), JSON.stringify(actual));
        assert.ok(actual.height > 460 && actual.height < 600);
      }
      assert.equal(actual.bodyHeight, actual.height);
      assert.equal(actual.bodyWidth, actual.requested);
      assert.ok(actual.last <= actual.footer && actual.last > 0);
      await driver.evaluate(() => {
        const popup = chrome.extension.getViews({ type: "popup" })[0];
        popup.document.documentElement.style.cssText = "width:1400px;height:1000px";
      });
      await driver.waitForFunction(width => chrome.extension.getViews({ type: "popup" })[0].innerWidth > width, actual.width);
      const cap = await driver.evaluate(() => {
        const popup = chrome.extension.getViews({ type: "popup" })[0];
        return [popup.innerWidth, popup.innerHeight];
      });
      if (screen === "1440x1000") assert.deepEqual(cap, [800, 600]);
      else assert.ok(cap[0] <= 800 && cap[1] === actual.height);
      t.diagnostic(JSON.stringify({ chrome: context.browser().version(), screen, cap, actual }));
    } finally {
      await context.close();
    }
  });
}
