#!/usr/bin/env node
// Run against the integrated real Web host; never generates fixtures or pixels.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { resolve, sep } from "node:path";
import { createRequire } from "node:module";
import { promisify } from "node:util";
import { execFile } from "node:child_process";

const [url, fixtureArgument, outputArgument] = process.argv.slice(2);
if (!url || !fixtureArgument || !outputArgument) {
  throw new Error("用法：node tools/images/browser-evidence.mjs <已集成宿主URL> <media fixture目录> <证据输出目录>；不会启动构建、安装或复制输入。");
}
const fixtures = resolve(fixtureArgument);
const output = resolve(outputArgument);
const manifestBytes = await readFile(resolve(fixtures, "manifest.json"));
const manifest = JSON.parse(manifestBytes);
const samples = manifest.samples.filter(sample => sample.category === "image");
assert.equal(samples.length, 7, "The seven prepared media fixture image inputs are required");
for (const sample of samples) {
  sample.absolute = resolve(fixtures, sample.path);
  assert(sample.absolute.startsWith(fixtures + sep));
  const hash = createHash("sha256");
  let bytes = 0;
  for await (const block of createReadStream(sample.absolute)) { hash.update(block); bytes += block.length; }
  assert.equal(bytes, sample.bytes);
  assert.equal(hash.digest("hex"), sample.sha256);
}
await mkdir(output, { recursive: true });
const require = createRequire(new URL("../../apps/web/package.json", import.meta.url));
const { chromium } = require("playwright");
// Local launch and original paths: do not use a remote browser upload/copy for
// the two 201 MiB TIFFs. The File remains an immutable OS-backed browser object.
const browser = await chromium.launch({ headless: true });
const context = await browser.newContext({ viewport: { width: 1280, height: 900 } });
const page = await context.newPage();
const cdp = await browser.newBrowserCDPSession();
const command = promisify(execFile);
const evidence = { schema: 1, kind: "real-browser-image-pipeline", url,
  manifestSha256: createHash("sha256").update(manifestBytes).digest("hex"),
  browser: browser.version(), samples: [], races: [],
  memoryMeaning: "OS RSS by Chromium process; sums double-count shared pages. Rust reservations exclude decoder scratch/GPU. No FPS claim.",
  result: "incomplete" };

async function memory() {
  try {
    const { processInfo } = await cdp.send("SystemInfo.getProcessInfo");
    const ids = processInfo.map(process => process.id).filter(Number.isInteger);
    const { stdout } = await command("ps", ["-o", "pid=,rss=", "-p", ids.join(",")]);
    return stdout.trim().split("\n").map(row => {
      const [pid, rssKiB] = row.trim().split(/\s+/).map(Number);
      return { pid, rssBytes: rssKiB * 1024, type: processInfo.find(process => process.id === pid)?.type ?? "unknown" };
    });
  } catch (error) { return { unavailable: String(error.message) }; }
}
async function inspect() { return page.evaluate(() => window.__troveImages?.inspect() ?? null); }
async function select(sample) {
  const before = JSON.stringify((await inspect())?.state.source.identity);
  await page.getByLabel("Choose media files").setInputFiles(sample.absolute);
  await page.waitForFunction(previous => {
    const value = window.__troveImages?.inspect();
    return value && JSON.stringify(value.state.source.identity) !== previous
      && ["Submitted", "DerivativeRequired", "Unsupported", "Failed"].includes(value.state.phase);
  }, before, { timeout: 30_000 });
  return inspect();
}
function checkBudget(snapshot) {
  assert(BigInt(snapshot.budget.compressedBytes) <= 32n * 1024n * 1024n);
  assert(BigInt(snapshot.budget.decodedBytes) <= 128n * 1024n * 1024n);
  assert(snapshot.budget.inFlight <= 8);
  assert(snapshot.budget.resources <= 512);
  assert(snapshot.counters.peakActiveDecodes <= 1);
}
function closeTo(actual, expected, tolerance) {
  for (let i = 0; i < expected.length; i++) assert(Math.abs(actual[i] - expected[i]) <= tolerance,
    `Actual ${actual} differs from media fixture oracle ${expected}`);
}

try {
  await page.goto(url);
  for (const sample of samples) {
    const rssBefore = await memory();
    const started = performance.now();
    let snapshot = await select(sample);
    checkBudget(snapshot);
    const row = { identity: sample.identity, sourceSha256: sample.sha256, rssBefore,
      selectionToFirstObservedStateMs: performance.now() - started };
    if (sample.identity.includes("large")) {
      assert.equal(snapshot.state.phase, "DerivativeRequired");
      assert.equal(snapshot.counters.realDecodes, 0);
      assert.equal(snapshot.counters.sourceReads, 0, "Only Rust's 256 KiB probe may read the giant input");
      assert.equal(snapshot.budget.decodedBytes, "0");
      assert.equal(snapshot.state.header.layout.tag, sample.identity.includes("tile") ? "Tiles" : "Strips");
      assert.equal(snapshot.state.derivative.reason, sample.identity.includes("tile") ? "TileReaderRequired" : "WholeDecodeLimit");
    } else {
      assert.equal(snapshot.state.phase, "Submitted", "Unsupported/Failed remains an acceptance failure for this tested browser");
      await page.evaluate(async () => {
        window.__troveImages.animate(false);
        await window.__troveImages.view({ width: 512, height: 512, zoom: 1, centerX: 0.5, centerY: 0.5 });
      });
      snapshot = await inspect();
      assert.equal(snapshot.state.submitted.generation, snapshot.state.generation);
      row.pixels = await page.evaluate(() => window.__troveImages.pixels());
      if (sample.identity === "image-alpha") {
        row.pixels.forEach((pixel, i) => closeTo([pixel[3]], [[0], [64], [128], [255]][i], 1));
      } else {
        const colors = [[220, 32, 32, 255], [32, 200, 32, 255], [32, 64, 220, 255], [230, 210, 32, 255]];
        const expected = sample.identity === "image-orientation" ? [colors[2], colors[0], colors[3], colors[1]] : colors;
        row.pixels.forEach((pixel, i) => closeTo(pixel, expected[i], sample.identity === "image-orientation" ? 18 : 3));
      }
      if (sample.identity === "image-orientation") {
        assert.equal(snapshot.state.metadata.width, 360);
        assert.equal(snapshot.state.metadata.height, 640);
      }
      if (sample.identity === "image-animation") {
        assert.equal(snapshot.state.metadata.frameCount, 8);
        await page.evaluate(() => window.__troveImages.animate(true));
        row.animation = [];
        for (let i = 0; i < 6; i++) {
          const previous = (await inspect()).state.submitted.frameIndex;
          // The existing host's real RAF clock must drive these actual decodes.
          await page.waitForFunction(frame => {
            const state = window.__troveImages.inspect().state;
            return state.phase === "Submitted" && state.submitted?.generation === state.generation
              && state.submitted?.frameIndex !== frame;
          }, previous);
          row.animation.push({ observedAt: performance.now(), snapshot: await inspect() });
        }
        await page.evaluate(() => window.__troveImages.animate(false));
        await page.evaluate(async () => {
          await Promise.all(Array.from({ length: 12 }, (_, index) => window.__troveImages.view({
            width: 512, height: 512, zoom: index + 1, centerX: index / 12, centerY: 0.5,
          })));
        });
        snapshot = await inspect();
        assert.equal(snapshot.state.submitted.generation, snapshot.state.generation);
        checkBudget(snapshot);
        evidence.races.push({ kind: "coalesced-zoom-after-real-GIF-decodes", snapshot });
      }
    }
    row.snapshot = snapshot;
    row.elapsedMs = performance.now() - started;
    row.rssAfter = await memory();
    await page.screenshot({ path: resolve(output, `${sample.identity}.png`), fullPage: true });
    evidence.samples.push(row);
    await page.evaluate(() => window.__troveImages.close());
    const closed = await inspect();
    assert.equal(closed.state.phase, "Closed");
    assert.equal(closed.budget.resources, 0);
    assert.equal(closed.budget.inFlight, 0);
    assert.equal(closed.budget.compressedBytes, "0");
    assert.equal(closed.budget.decodedBytes, "0");
  }
  // Dispatch two actual file selections through the existing product host.
  const rgb = samples.find(sample => sample.identity === "image-rgb");
  const alpha = samples.find(sample => sample.identity === "image-alpha");
  await page.getByLabel("Choose media files").setInputFiles(rgb.absolute);
  await page.getByLabel("Choose media files").setInputFiles(alpha.absolute);
  await page.waitForFunction(() => {
    const state = window.__troveImages?.inspect().state;
    return state?.phase === "Submitted" && state.metadata?.width === 512 && state.metadata?.height === 512;
  });
  evidence.races.push({ kind: "real-file-fast-switch-final-alpha", snapshot: await inspect() });
  const gif = samples.find(sample => sample.identity === "image-animation");
  await select(gif);
  await page.evaluate(async () => {
    const changed = window.__troveImages.view({ width: 500, height: 500, zoom: 3, centerX: 0.3, centerY: 0.7 });
    await Promise.resolve();
    if (window.__troveImages.inspect().counters.activeDecodes !== 1) {
      throw new Error("Cancellation case did not intersect a real decoder operation; no cancellation evidence was collected");
    }
    const closed = window.__troveImages.close();
    await changed.catch(error => { if (!["Cancelled", "Stale", "Closed"].includes(error.variant)) throw error; });
    await closed;
  });
  const drained = await inspect();
  assert.equal(drained.budget.resources, 0);
  assert.equal(drained.counters.activeDecodes, 0);
  evidence.races.push({ kind: "close-during-real-decode", snapshot: drained, rss: await memory() });
  evidence.result = "passed-contracts-and-readbacks-screen-images-require-inspection";
} catch (error) {
  evidence.failure = String(error.stack ?? error);
  throw error;
} finally {
  await writeFile(resolve(output, "browser-images.json"), JSON.stringify(evidence, null, 2));
  await context.close();
  await browser.close();
}
