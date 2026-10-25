import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import type { Page } from "playwright/test";
import { boot, closed, expect, sample, test as base } from "./fixtures.ts";
import type { VideoChannelInput } from "../src/video/channel.ts";
import type { MediaCloseResult, TroveMediaLease, TroveMediaSession } from "@trove/media-ui/bindings";

const corpus = process.env.TROVE_MEDIA_CORPUS!;
const manifest = JSON.parse(readFileSync(join(corpus, "manifest.json"), "utf8")) as {
  samples: { identity: string; actual: { pts_seconds: number[]; duration_seconds: number; seek_targets_seconds: number[] } }[];
  files: { path: string; sha256: string }[];
};
export function videoSample(identity: string) {
  const entry = sample(identity);
  const actual = manifest.samples.find(value => value.identity === identity)!.actual;
  return { ...entry, actual };
}
export function webVtt() {
  const path = "support/subtitles.srt";
  const bytes = readFileSync(join(corpus, path));
  expect(createHash("sha256").update(bytes).digest("hex")).toBe(manifest.files.find(value => value.path === path)!.sha256);
  // A deterministic test-side format fixture, not product SRT support.
  return "WEBVTT\n\n" + bytes.toString("utf8").replace(/(\d{2}:\d{2}:\d{2}),(\d{3})/g, "$1.$2");
}
interface Row { method: string; path: string; range: string; ifMatch: string; status: number; bytes: number; disconnected: boolean; headersSent: boolean }
type RenewBody = "blocked" | "disconnect" | "utf8" | "json";
export interface VideoServer {
  rows: Row[];
  select(identity: string): VideoChannelInput;
  padded(): VideoChannelInput;
  largeMoov(): VideoChannelInput;
  expire(): void;
  expireAfter(milliseconds: number): void;
  changeOnRenew(): void;
  corruptNextRange(): void;
  blockRenew(): void;
  renewBody(mode: RenewBody): void;
  release(): void;
}
export const test = base.extend<{}, { videoServer: VideoServer }>({
  videoServer: [async ({}, use) => {
    const rows: Row[] = [];
    let entry = videoSample("video-1080p");
    let expiry = Infinity;
    let changed = false;
    let corrupt = false;
    let blocked = false;
    let bodyMode: RenewBody | null = null;
    let release = () => {};
    let gate = Promise.resolve();
    const descriptor = (): VideoChannelInput => ({ name: entry.path, size: entry.bytes, sourceId: entry.sha256,
      channelId: `m07:${entry.identity}`, version: entry.etag,
      path: "/__video-contract__/bytes", renewPath: "/__video-contract__/renew" });
    const server = createServer((request, response) => {
      const row: Row = { method: request.method ?? "", path: request.url ?? "", range: request.headers.range ?? "",
        ifMatch: String(request.headers["if-match"] ?? ""), status: 0, bytes: 0, disconnected: false, headersSent: false };
      rows.push(row);
      response.on("close", () => { if (!response.writableEnded) row.disconnected = true; });
      const end = (status: number, bytes: Buffer, headers: Record<string, string> = {}) => {
        row.status = status; row.bytes = bytes.byteLength;
        response.writeHead(status, { "Cache-Control": "no-store", "Content-Length": String(bytes.byteLength), ...headers });
        row.headersSent = true;
        response.end(bytes);
      };
      void (async () => {
        if (row.ifMatch !== entry.etag) { end(412, Buffer.alloc(0)); return; }
        if (row.path.endsWith("/renew") && row.method === "POST") {
          if (blocked) await gate;
          if (response.destroyed) return;
          const current = descriptor();
          const mode = bodyMode;
          const bytes = mode === "utf8" ? Buffer.from([0xff, 0xff]) : mode === "json" ? Buffer.from("{!")
            : Buffer.from(JSON.stringify({ sourceId: current.sourceId, channelId: current.channelId,
              version: changed ? '"different-version"' : current.version, size: current.size }));
          expiry = Infinity;
          if (mode === "blocked" || mode === "disconnect") {
            row.status = 200;
            response.writeHead(200, { "Cache-Control": "no-store", "Content-Length": String(bytes.length), "Content-Type": "application/json" });
            response.flushHeaders(); row.headersSent = true;
            response.write(bytes.subarray(0, 1)); row.bytes = 1;
            await gate;
            if (response.destroyed) return;
            if (mode === "disconnect") { response.destroy(); return; }
            response.end(bytes.subarray(1)); row.bytes = bytes.length;
            return;
          }
          end(200, bytes, { "Content-Type": "application/json" });
          return;
        }
        if (row.path !== "/__video-contract__/bytes" || row.method !== "GET") { end(404, Buffer.alloc(0)); return; }
        if (Date.now() >= expiry) { end(401, Buffer.alloc(0)); return; }
        const match = /^bytes=(\d+)-(\d+)$/.exec(row.range);
        if (!match) { end(400, Buffer.alloc(0)); return; }
        const start = Number(match[1]); const last = Number(match[2]);
        if (start < 0 || last < start || last >= entry.bytes || last - start + 1 > 262_144) { end(416, Buffer.alloc(0)); return; }
        const wrong = corrupt; corrupt = false;
        end(206, entry.data.subarray(start, last + 1), { "Content-Type": "application/octet-stream", ETag: entry.etag,
          "Content-Range": `bytes ${wrong ? start + 1 : start}-${last}/${entry.bytes}` });
      })().catch(() => response.destroy());
    });
    await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(4197, "127.0.0.1", resolve); });
    try {
      await use({ rows,
        select(identity) { release(); entry = videoSample(identity); expiry = Infinity; changed = false; corrupt = false; blocked = false; bodyMode = null; return descriptor(); },
        padded() {
          const original = videoSample("video-1080p");
          const padding = Buffer.alloc(16_777_216);
          padding.writeUInt32BE(padding.length, 0); padding.write("free", 4, "ascii");
          const data = Buffer.concat([original.data, padding]);
          const hash = createHash("sha256").update(data).digest("hex");
          entry = { ...original, path: "video/1080p-with-free-box.mp4", data, bytes: data.length, sha256: hash, etag: `"${hash}"` };
          expiry = Infinity; changed = false; corrupt = false; blocked = false; bodyMode = null;
          return descriptor();
        },
        largeMoov() {
          release();
          const original = videoSample("video-1080p");
          const data = Buffer.from(original.data);
          let position = 0;
          while (data.toString("ascii", position + 4, position + 8) !== "moov") {
            const size = data.readUInt32BE(position);
            if (size < 8 || position + size >= data.length) throw new Error("media fixture MP4 has no ordinary moov box");
            position += size;
          }
          const originalSize = data.readUInt32BE(position);
          const movie = Buffer.from(data.subarray(position, position + originalSize));
          // Preserve stco offsets by replacing the old moov with an equal-size
          // free box. Its unchanged children move into a tail moov containing
          // one valid 64 MiB free child and an extended-size box header.
          data.write("free", position + 4, "ascii");
          const padding = Buffer.alloc(67_108_864);
          padding.writeUInt32BE(padding.length, 0); padding.write("free", 4, "ascii");
          const header = Buffer.alloc(16);
          header.writeUInt32BE(1, 0); header.write("moov", 4, "ascii");
          header.writeBigUInt64BE(BigInt(16 + originalSize - 8 + padding.length), 8);
          const enlarged = Buffer.concat([data, header, movie.subarray(8), padding]);
          const hash = createHash("sha256").update(enlarged).digest("hex");
          entry = { ...original, path: "video/1080p-large-moov.mp4", data: enlarged, bytes: enlarged.length, sha256: hash, etag: `"${hash}"` };
          expiry = Infinity; changed = false; corrupt = false; blocked = false; bodyMode = null;
          return descriptor();
        },
        expire() { expiry = 0; }, expireAfter(milliseconds) { expiry = Date.now() + milliseconds; },
        changeOnRenew() { changed = true; }, corruptNextRange() { corrupt = true; },
        blockRenew() { blocked = true; gate = new Promise<void>(resolve => { release = resolve; }); },
        renewBody(mode) { bodyMode = mode; gate = new Promise<void>(resolve => { release = resolve; }); },
        release() { release(); blocked = false; },
      });
    } finally { release(); server.closeAllConnections(); await new Promise<void>(resolve => server.close(() => resolve())); }
  }, { scope: "worker" }],
});
export { boot, closed, expect };

interface ErrorEvidence { variant: string | null; name: string; message: string; stack: string | null }
interface CloseEvidence { firstError: ErrorEvidence | null; cleanupErrors: (ErrorEvidence | null)[]; omittedCleanupErrors: number }
declare global {
  interface Window {
    __videoContractElement: HTMLVideoElement;
    __videoContractUrl: string;
    __videoContractLease: TroveMediaLease | null;
    __videoContractClosed: boolean;
    __videoContractCloseResult: MediaCloseResult | null;
    __videoContractCloseWaitError: string | null;
    __videoContractObjects: { urls: Set<string>; media: MediaSource[] };
    __videoContractFailures: {
      reports: { generation: string; sequence: string; event: string; phaseBefore: string;
        error: ErrorEvidence | null; result: CloseEvidence | null }[];
      native: { trusted: boolean; code: number | null; message: string | null }[];
      dropped: number;
    };
    __videoContractAudio: { context: AudioContext; source: MediaElementAudioSourceNode; analyser: AnalyserNode };
  }
}

/** Capture real failure carriers before FFI serialization loses the JS stack. */
export async function observeVideoFailures(page: Page) {
  await page.evaluate(async () => {
    const api = (await window.__troveMedia.ready).trove_ffi;
    const evidence: Window["__videoContractFailures"] = window.__videoContractFailures = { reports: [], native: [], dropped: 0 };
    const describe = (error: InstanceType<typeof api.MediaError> | null): ErrorEvidence | null => error
      ? { variant: error.variant ?? null, name: error.name, message: error.message.slice(0, 512), stack: error.stack?.slice(0, 4096) ?? null } : null;
    const reportBackend = api.TroveMediaSession.prototype.reportBackend;
    api.TroveMediaSession.prototype.reportBackend = function(this: TroveMediaSession, report) {
      const event = report.event;
      if (["Failed", "Unsupported", "Closed"].includes(event.tag)) {
        if (evidence.reports.length < 32) evidence.reports.push({ generation: report.generation.toString(),
          sequence: report.sequence.toString(), event: event.tag, phaseBefore: this.snapshot().phase,
          error: event.tag === "Failed" ? describe(event.error) : null,
          result: event.tag === "Closed" ? { firstError: describe(event.result.firstError),
            cleanupErrors: event.result.cleanupErrors.map(describe), omittedCleanupErrors: event.result.omittedCleanupErrors } : null });
        else evidence.dropped++;
      }
      return reportBackend.call(this, report);
    };
    document.addEventListener("error", event => {
      if (!(event.target instanceof HTMLMediaElement)) return;
      if (evidence.native.length < 32) evidence.native.push({ trusted: event.isTrusted,
        code: event.target.error?.code ?? null, message: event.target.error?.message.slice(0, 512) ?? null });
      else evidence.dropped++;
    }, true);
  });
}

export async function audioProbe(page: Page) {
  await page.evaluate(async () => {
    const context = new AudioContext();
    const source = context.createMediaElementSource(window.__videoContractElement);
    const analyser = context.createAnalyser();
    analyser.fftSize = 4096;
    source.connect(analyser); analyser.connect(context.destination);
    window.__videoContractAudio = { context, source, analyser };
    await context.resume();
  });
}
export async function tone(page: Page): Promise<number> {
  return page.evaluate(async () => {
    const { analyser, context } = window.__videoContractAudio;
    const bins = new Float32Array(analyser.frequencyBinCount);
    const started = performance.now();
    while (performance.now() - started < 2000) {
      await new Promise<void>(resolve => requestAnimationFrame(() => resolve()));
      analyser.getFloatFrequencyData(bins);
      let peak = 1;
      for (let index = 2; index < bins.length; index++) if (bins[index]! > bins[peak]!) peak = index;
      if (bins[peak]! > -50) return peak * context.sampleRate / analyser.fftSize;
    }
    throw new Error("No decoded audio energy reached the actual media element analyser");
  });
}
export async function closeAudio(page: Page) {
  await page.evaluate(async () => {
    const audio = window.__videoContractAudio;
    audio.source.disconnect(); audio.analyser.disconnect();
    await audio.context.close();
  });
}
export async function observeObjects(page: Page) {
  await page.addInitScript(() => {
    const urls = new Set<string>();
    const media: MediaSource[] = [];
    window.__videoContractObjects = { urls, media };
    const create = URL.createObjectURL.bind(URL);
    const revoke = URL.revokeObjectURL.bind(URL);
    URL.createObjectURL = object => {
      const url = create(object); urls.add(url);
      if (typeof MediaSource !== "undefined" && object instanceof MediaSource) media.push(object);
      return url;
    };
    URL.revokeObjectURL = url => { urls.delete(url); revoke(url); };
  });
}
export async function openChannel(page: Page, channel: VideoChannelInput, subtitles?: string) {
  await page.evaluate(async ({ channel, subtitles }) => {
    const mount = document.querySelector<HTMLElement>(".native-surface")!;
    await window.__troveMedia.open({ videoChannel: channel,
      ...(subtitles ? { videoSubtitles: [{ file: new File([subtitles], "m02.vtt", { type: "text/vtt" }), label: "media fixture captions", language: "en" }] } : {}),
    }, "m07-channel", mount);
  }, { channel, subtitles });
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
  await page.evaluate(() => {
    window.__videoContractElement = document.querySelector("video")!;
    window.__videoContractUrl = window.__videoContractElement.currentSrc;
  });
}
export async function sameVideo(page: Page) {
  expect(await page.evaluate(() => document.querySelector("video") === window.__videoContractElement
    && window.__videoContractElement.currentSrc === window.__videoContractUrl)).toBe(true);
}
export async function seekFrame(page: Page, identity: string, target: number) {
  const pts = videoSample(identity).actual.pts_seconds.filter(value => value <= target + 0.000001).at(-1)!;
  await page.evaluate(position => window.__troveMedia.session()!.command({ tag: "Seek", positionUs: BigInt(Math.round(position * 1_000_000)) }), target);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().surface.video?.lastSeek?.target)).toBe(target);
  const actual = await page.evaluate(() => window.__troveMedia.inspect().surface.video!.lastSeek!);
  expect(Math.abs(actual.pts - pts)).toBeLessThanOrEqual(0.002);
  await sameVideo(page);
  return { target, expectedPts: pts, presentedPts: actual.pts };
}
export async function closeVideo(page: Page) {
  await page.evaluate(() => window.__troveMedia.close());
  await closed(page);
  await expect.poll(() => page.evaluate(() => ({ urls: window.__videoContractObjects.urls.size,
    media: window.__videoContractObjects.media.map(source => ({ state: source.readyState, buffers: source.sourceBuffers.length })),
    connected: window.__videoContractElement?.isConnected ?? false, src: window.__videoContractElement?.getAttribute("src") ?? null,
  }))).toMatchObject({ urls: 0, connected: false, src: null });
  expect(await page.evaluate(() => window.__videoContractObjects.media.every(source => source.readyState === "closed" && source.sourceBuffers.length === 0))).toBe(true);
}
