import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const [bindings, playwright, mode = 'contract'] = process.argv.slice(2);
assert(bindings && playwright && ['contract', 'probe'].includes(mode),
  'usage: node opfs.mjs WASM_BINDGEN_OUTPUT_DIR PLAYWRIGHT_INDEX_MJS [contract|probe]');
const { chromium } = await import(pathToFileURL(resolve(playwright)).href);
const rows = Number(process.env.TROVE_SEARCH_FIXTURE_ITEMS ?? (mode === 'probe' ? 1_000_000 : 0));
const hotRounds = Number(process.env.TROVE_SEARCH_HOT_ROUNDS ?? 20);
const coldRounds = Number(process.env.TROVE_SEARCH_COLD_ROUNDS ?? 3);
assert(Number.isSafeInteger(rows) && rows >= 0 && rows <= 1_000_000);
assert([hotRounds, coldRounds].every(rounds => Number.isSafeInteger(rounds) && rounds >= 1 && rounds <= 256));

const assets = new Map([
  ['/bindings.js', ['text/javascript', 'bindings.js']],
  ['/bindings_bg.wasm', ['application/wasm', 'bindings_bg.wasm']],
]);
const html = '<!doctype html><title>Catalog search OPFS fixture</title>';
const worker = `import init, { catalog_search_contract, catalog_search_reopen,
  catalog_search_probe_prepare, catalog_search_probe_measure } from '/bindings.js';
const reportError = (error) => self.postMessage({ error: error?.stack ?? String(error) });
self.addEventListener('error', (event) => {
  event.preventDefault();
  reportError(event.error ?? event.message);
});
self.addEventListener('unhandledrejection', (event) => {
  event.preventDefault();
  reportError(event.reason);
});
try {
  await init();
  const params = new URLSearchParams(self.location.search);
  let result;
  switch (params.get('operation')) {
    case 'prepare': result = JSON.parse(await catalog_search_probe_prepare(${rows})); break;
    case 'warm': result = JSON.parse(await catalog_search_probe_measure(undefined, ${hotRounds})); break;
    case 'cold': result = JSON.parse(await catalog_search_probe_measure(Number(params.get('case')), 1)); break;
    case 'reopen': result = { reopened: await catalog_search_reopen() }; break;
    default: result = { report: JSON.parse(await catalog_search_contract(${rows})) };
  }
  self.postMessage({ result });
} catch (error) { reportError(error); }`;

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
let context;
let profile;
try {
  const options = { channel: 'chrome', headless: true };
  if (mode === 'probe') {
    profile = await mkdtemp(join(tmpdir(), 'trove-search-opfs-'));
    context = await chromium.launchPersistentContext(profile, options);
  } else {
    browser = await chromium.launch(options);
    context = await browser.newContext();
  }
  const page = context.pages()[0] ?? await context.newPage();
  await page.goto(`http://127.0.0.1:${server.address().port}`);
  const result = await page.evaluate(async ({ mode, coldRounds }) => {
    const run = (url) => new Promise((resolve, reject) => {
      const worker = new Worker(url, { type: 'module' });
      worker.onmessage = ({ data }) => {
        worker.terminate();
        if (data.error) reject(new Error(`${url}: ${data.error}`));
        else resolve(data.result);
      };
      worker.onerror = ({ message }) => {
        worker.terminate();
        reject(new Error(`${url}: ${message}`));
      };
    });
    const storage = await navigator.storage.estimate();
    let result;
    if (mode === 'probe') {
      const prepared = await run('/worker.js?operation=prepare');
      const cold = [];
      for (let round = 0; round < coldRounds; round++) {
        for (let query = 0; query < prepared.queries; query++) {
          cold.push(await run(`/worker.js?operation=cold&case=${query}`));
        }
      }
      const hot = await run('/worker.js?operation=warm');
      result = { prepared, cold, hot };
    } else {
      const { report } = await run('/worker.js');
      const { reopened } = await run('/worker.js?operation=reopen');
      result = { report, reopened };
    }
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
    return { ...result, opfs: { ...await count(vfs), reported_quota_bytes: storage.quota } };
  }, { mode, coldRounds });
  if (mode === 'contract') assert.equal(result.reopened, true);
  assert(result.opfs.files > 0 && result.opfs.bytes > 0, 'expected physical OPFS files');
  const chrome = context.browser()?.version()
    ?? await page.evaluate(() => navigator.userAgent.match(/Chrome\/([0-9.]+)/)?.[1]);
  console.log(JSON.stringify({ ...result, chrome }));
} finally {
  try {
    await context?.close();
    await browser?.close();
  } finally {
    await new Promise((done) => server.close(done));
    if (profile) await rm(profile, { recursive: true, force: true });
  }
}
