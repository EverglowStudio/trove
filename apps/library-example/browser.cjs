const { createRequire } = require("node:module");
const { join } = require("node:path");
const { chromium } = createRequire(join(__dirname, "../web/package.json"))("playwright");

async function run() {
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const context = await browser.newContext();
    const page = await context.newPage();
    // Serve only the checked-in example and its generated static files. No network backend.
    const origin = "http://127.0.0.1";
    await context.route("**/*", async route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin ||
        !/^\/(apps\/library-example\/(index.html|worker.mjs|consume.mjs)|target\/bindings\/library-wasm\/(src|artifacts)\/.+\.(js|wasm))$/.test(url.pathname)) {
        return route.abort();
      }
      return route.fulfill({ path: join(__dirname, "../..", url.pathname) });
    });
    await page.goto(origin + "/apps/library-example/index.html");
    const result = await page.evaluate(() => new Promise((resolve, reject) => {
      const worker = new Worker("./worker.mjs", { type: "module" });
      worker.onerror = event => reject(new Error(event.message || "Worker failed to load"));
      worker.onmessage = ({ data }) => {
        if (data.line) {
          const item = document.createElement("li");
          item.textContent = data.line;
          document.querySelector("ol").append(item);
        } else {
          worker.terminate();
          if (data.error) reject(new Error(data.error));
          else resolve(data.result);
        }
      };
      const canvas = document.querySelector("canvas").transferControlToOffscreen();
      worker.postMessage(canvas, [canvas]);
    }));
    console.log(JSON.stringify({ chrome: browser.version(), ...result }));
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
