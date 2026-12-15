import { readFile } from "node:fs/promises";

// The public module graph runs unmodified except for the installed adapter
// entry point. Every request, including images, is resolved in memory.
export async function openCapturePopup(page, descriptor, { images, state, sidePanel = false } = {}) {
  const origin = "https://popup.invalid";
  const missing = [];
  const installed = `
    import { registerSiteAdapter } from "./registry.js";
    export function registerInstalledAdapters() {
      registerSiteAdapter({
        id: "fixture", provider: "trove.fixture", matchesUrl: () => true,
        extractCapture: () => window.captureFixture
      });
    }`;
  await page.route("**/*", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname;
    if (url.origin === origin && /^\/(?:popup\.(?:html|css)|(?:adapters\/)?[a-z0-9-]+\.js)$/.test(path)) {
      const body = path === "/adapters/installed.js" ? installed : await readFile(new URL(`..${path}`, import.meta.url));
      const contentType = path.endsWith(".html") ? "text/html" : path.endsWith(".css") ? "text/css" : "text/javascript";
      return route.fulfill({ body, contentType });
    }
    if (images.has(url.href)) return route.fulfill({ body: images.get(url.href), contentType: "image/svg+xml" });
    missing.push(url.href);
    await route.abort();
  });
  await page.addInitScript(({ descriptor, state }) => {
    window.captureFixture = descriptor;
    const tab = { id: 1, windowId: 1, url: "https://capture.invalid/item" };
    Object.defineProperty(window, "chrome", { configurable: true, value: {
      tabs: { query: async () => [tab] },
      scripting: { executeScript: async () => [] },
      storage: { session: { async setAccessLevel() {}, async get() { return {}; }, async set() {}, async remove() {} } },
      permissions: { contains: async () => false, onAdded: { addListener() {} }, onRemoved: { addListener() {} } },
      runtime: { async sendMessage(message) {
        if (message.type === "bridge_snapshot") return { connected: Boolean(state), state };
        if (message.action?.kind === "check_catalog_dedup") {
          return { result: { type: "catalog_dedup", dedup: { existing_media_ids: ["image-0"] } } };
        }
        return {};
      } }
    } });
  }, { descriptor, state });
  await page.goto(`${origin}/popup.html${sidePanel ? "?view=sidepanel" : ""}`);
  await page.waitForFunction((count) =>
    document.querySelectorAll("#capture-items-list > [data-item-index]").length === count, descriptor.items.length);
  return missing;
}
