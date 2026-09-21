import assert from "node:assert/strict";
import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import test from "node:test";

// Reuse the coordinator's existing Playwright dependency; never install a runner
// or browser. This drives the real popup HTML/module, with synthetic platform I/O.
const packagePath = process.env.TROVE_BROWSER_TEST_PACKAGE;
assert.ok(packagePath, "set TROVE_BROWSER_TEST_PACKAGE to the existing Trove apps/web/package.json");
const { chromium } = createRequire(packagePath)("playwright");
const endpoint = "http://127.0.0.1:19281/v1/browser/captures";

async function popupServer() {
  const assets = new Map();
  for (const name of ["popup.html", "popup.js", "popup.css", "protocol.js", "capture.js"]) {
    assets.set(`/${name}`, await readFile(new URL(`../${name}`, import.meta.url)));
  }
  const server = createServer((request, response) => {
    const asset = assets.get(request.url);
    if (!asset) { response.writeHead(404).end(); return; }
    const type = request.url.endsWith(".html") ? "text/html" : request.url.endsWith(".css") ? "text/css" : "text/javascript";
    response.writeHead(200, { "content-type": type, "content-length": asset.length, "cache-control": "no-store" }).end(asset);
  });
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  return { server, origin: `http://127.0.0.1:${server.address().port}` };
}

async function syntheticPlatform(page, origin) {
  await page.addInitScript(({ origin }) => {
    let pairing = { token: "synthetic-helper-connection-token-no-private-data", expires_at_ms: Date.now() + 3_600_000 };
    const tab = { id: 7, url: `${origin}/captured-page` };
    const snapshot = { url: tab.url, title: "Synthetic captured page", user_agent: "Trove loopback fixture", media: [
      { url: `${origin}/media-a.svg`, display_name: "Media A" },
      { url: `${origin}/media-b.svg`, display_name: "Media B" }
    ] };
    globalThis.fixtureCookieReads = 0;
    Object.defineProperty(globalThis, "chrome", { configurable: true, value: {
      storage: { session: {
        async setAccessLevel() {}, async get() { return { pairing }; },
        async set(value) { pairing = value.pairing; }, async remove() { pairing = undefined; }
      } },
      tabs: { async query() { return [tab]; }, async get() { return tab; } },
      scripting: { async executeScript() { return [{ result: structuredClone(snapshot) }]; } },
      permissions: { async request() { return true; }, async contains() { return true; } },
      cookies: {
        async getAllCookieStores() { return [{ id: "synthetic-store", tabIds: [7] }]; },
        async getAll() {
          globalThis.fixtureCookieReads++;
          return [{ name: "trove_fixture", value: "public-synthetic-cookie", path: "/" }];
        }
      }
    } });
  }, { origin });
}

for (const failure of ["network", "stop"]) {
  test(`popup ${failure} failure locks cookie/selection edits and retries the exact original capture`, { timeout: 30_000 }, async () => {
    const { server, origin } = await popupServer();
    let browser;
    try {
      // Fresh automation profile, never the user's browser/profile/session.
      browser = await chromium.launch({ channel: "chrome", headless: true });
      const page = await browser.newPage();
      page.setDefaultTimeout(10_000);
      const errors = [];
      page.on("pageerror", (error) => errors.push(error.message));
      await syntheticPlatform(page, origin);
      const requests = [];
      let stalled;
      let observeFirstRequest;
      const firstRequestObserved = new Promise((resolve) => { observeFirstRequest = resolve; });
      await page.route(endpoint, async (route) => {
        if (route.request().method() === "OPTIONS") {
          await route.fulfill({ status: 204, headers: { "access-control-allow-origin": origin,
            "access-control-allow-methods": "POST", "access-control-allow-headers": "authorization, content-type" } });
          return;
        }
        assert.equal(route.request().method(), "POST");
        const body = route.request().postData();
        requests.push(body);
        if (requests.length === 1) {
          if (failure === "stop") stalled = route;
          observeFirstRequest();
          if (failure === "network") await route.abort("failed");
          return;
        }
        const capture = JSON.parse(body);
        await route.fulfill({ status: 202, contentType: "application/json", headers: { "access-control-allow-origin": origin },
          body: JSON.stringify({ version: 1, capture_id: capture.capture_id, page_id: `page:${"a".repeat(64)}`,
            media_ids: capture.media.map(() => `media:${"b".repeat(64)}`), expires_at_ms: capture.expires_at_ms, state: "accepted" }) });
      });
      await page.goto(`${origin}/popup.html`);
      await page.waitForFunction(() => document.getElementById("status").textContent.startsWith("Connected for this browser session."));
      await page.locator("#scan").click();
      const mediaA = page.locator('#media input[value="0"]');
      const mediaB = page.locator('#media input[value="1"]');
      const session = page.locator("#session");
      await mediaA.check();
      await session.check();
      const requestSeen = page.waitForRequest((request) => request.url() === endpoint && request.method() === "POST");
      await page.locator("#send").click();
      await requestSeen;
      await firstRequestObserved;
      if (failure === "stop") {
        await page.locator("#cancel").click();
        // Release the intercepted transport after the popup has requested abort.
        await stalled.abort("aborted").catch(() => {});
      }
      await page.waitForFunction(() => !document.getElementById("send").disabled
        && document.getElementById("send").textContent === "Retry original handoff");
      assert.equal(requests.length, 1);
      const original = JSON.parse(requests[0]);
      assert.equal(original.media.length, 1);
      assert.equal(original.media[0].url, `${origin}/media-a.svg`);
      assert.ok(original.media[0].headers.values.some((header) => header.name === "cookie" && header.value === "trove_fixture=public-synthetic-cookie"));
      assert.ok(original.page.headers.values.some((header) => header.name === "cookie"));
      assert.equal(await page.locator("#pending").isVisible(), true);
      assert.match(await page.locator("#pending-summary").innerText(), /unconfirmed/);
      assert.equal(await page.locator("#pending-auth").innerText(), "Original sign-in authorization: included.");
      assert.deepEqual(await page.locator("#pending-media li").allTextContents(), ["Media A"]);
      for (const id of ["scan", "session", "forget", "token", "connect"]) {
        assert.equal(await page.locator(`#${id}`).isDisabled(), true, id);
      }
      assert.equal(await mediaA.isDisabled(), true);
      assert.equal(await mediaB.isDisabled(), true);

      // Real pointer actions cannot change the disabled cookie/selection controls.
      await session.click({ force: true });
      await mediaA.click({ force: true });
      await mediaB.click({ force: true });
      assert.equal(await session.isChecked(), true);
      assert.equal(await mediaA.isChecked(), true);
      assert.equal(await mediaB.isChecked(), false);
      // A queued edit event must also restore the displayed original authorization.
      await page.evaluate(() => {
        const session = document.getElementById("session");
        session.checked = false;
        session.dispatchEvent(new Event("change", { bubbles: true }));
        const a = document.querySelector('#media input[value="0"]');
        const b = document.querySelector('#media input[value="1"]');
        a.checked = false; b.checked = true;
        b.dispatchEvent(new Event("change", { bubbles: true }));
      });
      assert.equal(await session.isChecked(), true);
      assert.equal(await mediaA.isChecked(), true);
      assert.equal(await mediaB.isChecked(), false);
      assert.equal(requests.length, 1, "conflicting edits must not submit anything");
      const cookieReads = await page.evaluate(() => globalThis.fixtureCookieReads);
      await page.getByRole("button", { name: "Retry original handoff", exact: true }).click();
      await page.waitForFunction(() => document.getElementById("pending").hidden);
      assert.equal(requests.length, 2);
      assert.equal(requests[1], requests[0], "the entire payload, ID, timestamp and cookies must remain unchanged");
      assert.equal(await page.evaluate(() => globalThis.fixtureCookieReads), cookieReads, "retry must not recapture credentials");

      // Only after a definite receipt may an explicit new selection create a new ID.
      assert.equal(await session.isEnabled(), true);
      await session.uncheck();
      await mediaA.uncheck();
      await mediaB.check();
      await page.getByRole("button", { name: "Send selected files", exact: true }).click();
      await page.waitForFunction(() => document.getElementById("pending").hidden && !document.getElementById("send").disabled);
      assert.equal(requests.length, 3);
      const next = JSON.parse(requests[2]);
      assert.notEqual(next.capture_id, original.capture_id);
      assert.deepEqual(next.media.map((media) => media.url), [`${origin}/media-b.svg`]);
      assert.ok(next.media.every((media) => media.headers.values.every((header) => header.name !== "cookie")));
      assert.ok(next.page.headers.values.every((header) => header.name !== "cookie"));
      assert.equal(await page.evaluate(() => globalThis.fixtureCookieReads), cookieReads);
      assert.deepEqual(errors, []);
    } finally {
      await browser?.close();
      await new Promise((resolve) => { server.close(resolve); server.closeAllConnections(); });
    }
  });
}
