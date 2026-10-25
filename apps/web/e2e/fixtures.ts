import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test as base } from "playwright/test";
import type { Page } from "playwright/test";
import type {} from "../src/contracts.ts";

const corpus = process.env.TROVE_MEDIA_CORPUS;
if (!corpus) throw new Error("Set TROVE_MEDIA_CORPUS to the prepared media fixture corpus directory; contracts never generate media.");
const directory = resolve(corpus);
const manifest = JSON.parse(readFileSync(resolve(directory, "manifest.json"), "utf8")) as {
  schema: number; status: string; samples: { identity: string; path: string; bytes: number; sha256: string }[];
};
if (manifest.schema !== 1 || manifest.status !== "inputs_prepared_formats_checked_not_product_validated") throw new Error("A completed media fixture manifest is required.");

export function sample(identity: string) {
  const entry = manifest.samples.find(value => value.identity === identity);
  if (!entry) throw new Error(`media fixture sample is required: ${identity}`);
  const path = resolve(directory, entry.path);
  if (!path.startsWith(directory + sep)) throw new Error("Sample path escapes the corpus.");
  const bytes = readFileSync(path);
  if (bytes.length !== entry.bytes || createHash("sha256").update(bytes).digest("hex") !== entry.sha256) throw new Error(`media fixture sample hash/size mismatch: ${identity}`);
  return { ...entry, path, data: bytes, etag: `"${entry.sha256}"` };
}

interface RequestEvidence { path: string; range: string; ifMatch: string; status: number; bytes: number; disconnected: boolean }
export interface RangeFixture { requests: RequestEvidence[]; release(): void }
export const test = base.extend<{}, { rangeServer: RangeFixture }>({
  rangeServer: [async ({}, use) => {
    const image = sample("image-rgb");
    const requests: RequestEvidence[] = [];
    let release: () => void = () => {};
    const gate = new Promise<void>(resolve => { release = resolve; });
    const server = createServer((request, response) => {
      const row: RequestEvidence = { path: request.url ?? "", range: request.headers.range ?? "",
        ifMatch: String(request.headers["if-match"] ?? ""), status: 0, bytes: 0, disconnected: false };
      requests.push(row);
      response.on("close", () => { if (!response.writableEnded) row.disconnected = true; });
      void (async () => {
        if (row.path.endsWith("/redirect")) { row.status = 302; response.writeHead(302, { Location: "/__media-contract__/redirected" }); response.end(); return; }
        if (row.path.endsWith("/changed") || row.ifMatch !== image.etag) { row.status = 412; response.writeHead(412); response.end(); return; }
        const match = /^bytes=(\d+)-(\d+)$/.exec(row.range);
        if (!match) { row.status = 400; response.writeHead(400); response.end(); return; }
        const start = Number(match[1]);
        const end = Number(match[2]);
        if (start < 0 || end < start || end >= image.bytes || end - start + 1 > 262_144) { row.status = 416; response.writeHead(416); response.end(); return; }
        if (row.path.endsWith("/slow")) await gate;
        if (response.destroyed) return;
        const bytes = image.data.subarray(start, end + 1);
        row.status = 206;
        row.bytes = bytes.length;
        response.writeHead(206, { "Content-Type": "image/png", "Content-Length": bytes.length,
          "Content-Range": `bytes ${row.path.endsWith("/wrong-range") ? start + 1 : start}-${end}/${image.bytes}`,
          ETag: image.etag, "Cache-Control": "no-store" });
        response.end(bytes);
      })().catch(() => response.destroy());
    });
    await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(4196, "127.0.0.1", resolve); });
    try { await use({ requests, release }); }
    finally { release(); server.closeAllConnections(); await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve())); }
  }, { scope: "worker" }],
});
export { expect };

export async function boot(page: Page): Promise<void> {
  const wasm = page.waitForResponse(response => new URL(response.url()).pathname.endsWith(".wasm"));
  await page.goto("/");
  const response = await wasm;
  expect(response.ok()).toBe(true);
  expect(response.headers()["content-type"]).toContain("application/wasm");
  const receipt = JSON.parse(readFileSync(fileURLToPath(new URL("../../../.artifacts/web/bindings.json", import.meta.url)), "utf8")) as {
    artifacts: { wasm: string; files: Record<string, string> };
  };
  expect(createHash("sha256").update(await response.body()).digest("hex")).toBe(receipt.artifacts.files[receipt.artifacts.wasm]);
  await expect.poll(() => page.evaluate(() => window.__troveMedia?.inspect().runtime)).toBe("ready");
  expect(await page.evaluate(() => window.crossOriginIsolated)).toBe(true);
}

export async function remote(page: Page, endpoint: string): Promise<void> {
  const image = sample("image-rgb");
  await page.getByRole("button", { name: "Open channel", exact: true }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Media name").fill("Pinned photo.png");
  await dialog.getByLabel("Server path").fill(`/__media-contract__/${endpoint}`);
  await dialog.getByLabel("Version (strong ETag)").fill(image.etag);
  await dialog.getByLabel("Size in bytes").fill(String(image.bytes));
  await dialog.getByRole("button", { name: "Open preview" }).click();
}

export async function closed(page: Page): Promise<void> {
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Closed");
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect())).toMatchObject({
    closeComplete: true, budget: { compressed: "0", decoded: "0", inFlight: 0, resources: 0 },
    surface: { elements: 0, objectUrls: 0 }, source: { activeReads: 0, closed: true },
  });
  await expect(page.getByRole("button", { name: "Open files", exact: true })).toBeEnabled();
}
