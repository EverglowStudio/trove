import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { expect } from "playwright/test";
import type { Page } from "playwright/test";
import type { TroveMediaReadTask, TroveMediaSession } from "../../src/bindings.ts";
import type { LibraryInput } from "./input.ts";
import type {} from "../../src/contracts.ts";
import type {} from "../../src/library/bootstrap.ts";
import type {} from "../../src/library/evidence.ts";

declare global {
  interface Window {
    __libraryContractSession: TroveMediaSession;
    __libraryContractVideo: HTMLVideoElement;
    __libraryContractUrl: string;
    __libraryContractRead: TroveMediaReadTask;
    __libraryContractReadObserver: AbortController;
    __libraryContractReadDone: Promise<boolean>;
  }
}

async function captureWasmNavigation(page: Page) {
  const inspector = await page.context().newCDPSession(page);
  try {
    // A binding can exceed the inspector buffer. Stream the original response
    // without issuing a second request or retaining the entire body.
    await inspector.send("Network.enable", { maxResourceBufferSize: 64 * 1024 * 1024, maxTotalBufferSize: 96 * 1024 * 1024 });
    const body = new Promise<{ url: string; status: number; digest: string }>((resolve, reject) => {
      const hash = createHash("sha256");
      let selected: { requestId: string; url: string; status: number } | null = null;
      let sequence: Promise<void> | undefined;
      inspector.on("Network.responseReceived", event => {
        if (sequence || !new URL(event.response.url).pathname.endsWith(".wasm")) return;
        selected = { requestId: event.requestId, url: event.response.url, status: event.response.status };
        // Chrome emits future chunks after its buffered prefix. Hash both in wire order.
        sequence = inspector.send("Network.streamResourceContent", { requestId: event.requestId })
          .then(({ bufferedData }) => { hash.update(bufferedData, "base64"); })
          .catch(reject);
      });
      inspector.on("Network.dataReceived", event => {
        const chunk = event.data;
        if (!sequence || event.requestId !== selected?.requestId || !chunk) return;
        sequence = sequence.then(() => { hash.update(chunk, "base64"); }).catch(reject);
      });
      inspector.on("Network.loadingFinished", event => {
        if (!sequence || !selected || event.requestId !== selected.requestId) return;
        const { url, status } = selected;
        selected = null;
        void sequence.then(() => resolve({ url, status, digest: hash.digest("hex") })).catch(reject);
      });
      inspector.on("Network.loadingFailed", event => {
        if (event.requestId === selected?.requestId) reject(new Error("The original WASM response failed before evidence capture completed."));
      });
      inspector.on("close", () => reject(new Error("The WASM evidence inspector closed before capture completed.")));
    });
    const wasm = page.waitForResponse(response => new URL(response.url()).pathname.endsWith(".wasm"));
    const [response, captured] = await Promise.all([wasm, body, page.goto("/")]);
    if (captured.url !== response.url() || captured.status !== response.status()) throw new Error("WASM evidence did not match the page's original response.");
    return { response, digest: captured.digest };
  } finally {
    // Release the bounded inspector buffer before any authenticated Library I/O.
    await inspector.detach();
  }
}

export async function bootWasm(page: Page): Promise<void> {
  const { response, digest } = await captureWasmNavigation(page);
  expect(response.ok()).toBe(true);
  expect(response.headers()["content-type"]).toContain("application/wasm");
  const receipt = JSON.parse(readFileSync(fileURLToPath(new URL("../../../../.artifacts/web/bindings.json", import.meta.url)), "utf8")) as {
    artifacts: { wasm: string; files: Record<string, string> };
  };
  expect(digest).toBe(receipt.artifacts.files[receipt.artifacts.wasm]);
  await expect.poll(() => page.evaluate(() => window.__troveMedia?.inspect().runtime)).toBe("ready");
  expect(await page.evaluate(() => window.crossOriginIsolated)).toBe(true);
}

export async function bootLibrary(page: Page, input: Pick<LibraryInput, "url" | "workspaceId" | "token">, url = input.url, token = input.token): Promise<void> {
  await page.addInitScript(connection => { window.__troveLibraryBootstrap = connection; }, { url, workspaceId: input.workspaceId, token });
  await bootWasm(page);
  await expect.poll(() => page.evaluate(() => Boolean(window.__troveLibrary))).toBe(true);
  await page.getByRole("button", { name: "Open library", exact: true }).click();
}

export async function libraryOpened(page: Page): Promise<void> {
  await expect.poll(() => page.evaluate(() => {
    const snapshot = window.__troveLibrary.inspect().snapshot;
    return snapshot && !snapshot.loading && !snapshot.closing && !snapshot.closed && snapshot.error === null;
  })).toBe(true);
}

export async function openVideo(page: Page, input: LibraryInput): Promise<void> {
  await libraryOpened(page);
  await page.evaluate(parent => window.__troveLibrary.library()!.showDirectory(parent), input.media.parentItemId);
  await expect.poll(() => page.evaluate(id => {
    const entry = window.__troveLibrary.inspect().snapshot?.entries.find(entry => entry.itemId === id);
    return entry?.file ? { hash: entry.file.hash, size: entry.file.size.toString() } : null;
  }, input.media.itemId)).toEqual({ hash: input.media.hash, size: input.media.size });
  await page.getByTestId(`library-item-${input.media.itemId}`).getByRole("button").click();
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
  const source = await page.evaluate(() => {
    window.__libraryContractSession = window.__troveMedia.session()!;
    window.__libraryContractVideo = document.querySelector("video")!;
    window.__libraryContractUrl = window.__libraryContractVideo.currentSrc;
    const state = window.__libraryContractSession.snapshot();
    return { identity: state.source.identity, size: state.source.size.toString(), channel: state.source.channel.tag,
      backend: state.capabilities?.backend, io: window.__troveMedia.inspect().source };
  });
  expect(source).toMatchObject({ identity: { tag: "Cas", hash: input.media.hash }, size: input.media.size,
    channel: "Pinned", backend: "mediabunny-mse", io: null });
}

export async function presentFrames(page: Page): Promise<void> {
  const before = await page.evaluate(() => Number(window.__libraryContractSession.snapshot().presentedReports));
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await expect.poll(() => page.evaluate(() => Number(window.__libraryContractSession.snapshot().presentedReports))).toBeGreaterThan(before + 2);
  await page.getByRole("button", { name: "Pause", exact: true }).click();
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Paused");
}

export async function sameMedia(page: Page): Promise<void> {
  expect(await page.evaluate(() => window.__troveMedia.session() === window.__libraryContractSession
    && document.querySelector("video") === window.__libraryContractVideo && window.__libraryContractVideo.currentSrc === window.__libraryContractUrl)).toBe(true);
}

export function tailRange(input: LibraryInput): { offset: string; length: number; range: string } {
  const length = 32_768;
  const start = BigInt(input.media.size) - BigInt(length);
  return { offset: start.toString(), length, range: `bytes=${start}-${BigInt(input.media.size) - 1n}` };
}

export async function readTail(page: Page, input: LibraryInput) {
  return page.evaluate(async ({ offset, length }) => {
    const api = await window.__troveMedia.ready;
    const session = window.__libraryContractSession;
    const task = session.readAt(session.snapshot().generation, BigInt(offset), length, "Visible");
    try {
      const buffer = await task.wait();
      try { return { bytes: buffer.length(), error: null }; }
      finally { window.__troveMedia.releaseReference(buffer); }
    } catch (error) {
      return { bytes: 0, error: error instanceof api.MediaError ? error.variant : "Unexpected" };
    } finally { window.__troveMedia.releaseReference(task); }
  }, tailRange(input));
}

export async function closeLibrary(page: Page, success = true): Promise<void> {
  const report = await page.evaluate(async () => {
    const first = await window.__troveLibrary.close();
    const second = await window.__troveLibrary.close();
    return { same: first === second, firstError: first?.firstError?.variant ?? null, mediaDrained: first?.mediaDrained };
  });
  expect(report.same).toBe(true);
  if (success) expect(report).toMatchObject({ firstError: null, mediaDrained: true });
  await expect.poll(() => page.evaluate(() => window.__troveLibrary.inspect())).toMatchObject({
    snapshot: { closed: true }, pending: 0,
    closeReport: { clientLocalDrained: true, cacheClosed: false, hostClosed: null },
    io: { closed: true, activeReads: 0, activeBodies: 0, cancellationObservers: 0, pendingCancels: 0 },
  });
  expect(await page.evaluate(() => window.__troveMedia.inspect().surface)).toMatchObject({ elements: 0, objectUrls: 0 });
}
