import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const [bindings, playwright] = process.argv.slice(2);
assert(bindings && playwright, 'usage: node opfs.mjs WASM_BINDGEN_OUTPUT_DIR PLAYWRIGHT_INDEX_MJS');
const { chromium } = await import(pathToFileURL(resolve(playwright)).href);
const generatedWorks = Number(process.env.TROVE_SEARCH_FIXTURE_ITEMS ?? 0);
assert(Number.isSafeInteger(generatedWorks) && generatedWorks >= 0 && generatedWorks <= 0xffffffff);

const assets = new Map([
  ['/bindings.js', ['text/javascript', 'bindings.js']],
  ['/bindings_bg.wasm', ['application/wasm', 'bindings_bg.wasm']],
]);
const html = '<!doctype html><title>Catalog search OPFS fixture</title>';
const worker = `import init, { catalog_search_contract, catalog_search_reopen } from '/bindings.js';
try {
  await init();
  const result = self.location.search
    ? { reopened: await catalog_search_reopen() }
    : { report: JSON.parse(await catalog_search_contract(${generatedWorks})) };
  self.postMessage(result);
} catch (error) { self.postMessage({ error: String(error) }); }`;

const server = createServer(async (request, response) => {
  const path = request.url.split('?')[0];
  const asset = assets.get(path);
  response.setHeader('cross-origin-opener-policy', 'same-origin');
  response.setHeader('cross-origin-embedder-policy', 'require-corp');
  if (path === '/') {
    response.setHeader('content-type', 'text/html');
    response.end(html);
  } else if (path === '/worker.js') {
    response.setHeader('content-type', 'text/javascript');
    response.end(worker);
  } else if (path === '/favicon.ico') {
    response.writeHead(204).end();
  } else if (asset) {
    try {
      const content = await readFile(resolve(bindings, asset[1]));
      response.setHeader('content-type', asset[0]);
      response.end(content);
    } catch {
      response.writeHead(404).end();
    }
  } else {
    response.writeHead(404).end();
  }
});
server.listen(0, '127.0.0.1');
await once(server, 'listening');

let browser;
try {
  browser = await chromium.launch({ channel: 'chrome', headless: true });
  const page = await browser.newPage();
  await page.goto(`http://127.0.0.1:${server.address().port}`);
  const result = await page.evaluate(async () => {
    const run = (url) => new Promise((resolve, reject) => {
      const worker = new Worker(url, { type: 'module' });
      worker.onmessage = ({ data }) => {
        worker.terminate();
        if (data.error) reject(new Error(data.error));
        else resolve(data);
      };
      worker.onerror = ({ message }) => {
        worker.terminate();
        reject(new Error(message));
      };
    });
    const { report } = await run('/worker.js');
    const { reopened } = await run('/worker.js?reopen');
    const root = await navigator.storage.getDirectory();
    const vfs = await root.getDirectoryHandle('.weft-demo-sqlite');
    const count = async (directory) => {
      let files = 0;
      let bytes = 0;
      for await (const entry of directory.values()) {
        if (entry.kind === 'file') {
          files++;
          bytes += (await entry.getFile()).size;
        } else {
          const inner = await count(entry);
          files += inner.files;
          bytes += inner.bytes;
        }
      }
      return { files, bytes };
    };
    return { report, reopened, opfs: await count(vfs) };
  });
  assert.equal(result.reopened, true);
  assert(result.opfs.files > 0 && result.opfs.bytes > 0, 'expected physical OPFS files');
  console.log(JSON.stringify({ ...result, chrome: browser.version() }));
} finally {
  await browser?.close();
  await new Promise((done) => server.close(done));
}
